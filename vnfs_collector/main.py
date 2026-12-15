# SPDX-License-Identifier: Apache-2.0
# Copyright (c) 2025 Vast Data Ltd.

import os
import sys
import urllib3
import logging
import argparse
import asyncio
import subprocess
from pathlib import Path
try:
    from importlib import metadata
except ImportError:
    import importlib_metadata as metadata

import yaml
from bcc import BPF, __version__
from stevedore.named import NamedExtensionManager, ExtensionManager

from vnfs_collector.logger import COLORS
from vnfs_collector.utils import (
    InvalidArgument,
    set_signal_handler,
    await_until_event_or_timeout,
    parse_args_options_from_namespace,
    maybe_list_parse,
    maybe_bool_parse,
    flatten_keys,
)
from vnfs_collector.nfsops import (
    StatsCollector,
    PidEnvMap,
    MountsMap,
    EnvTracer,
    MaintenanceScheduler,
    resolve_export_metrics,
    GROUP_FIELDS,
    STATKEYS,
    logger,
)
from vnfs_collector.bpf_mount_offsets import vfsmount_to_mnt_id_delta

urllib3.disable_warnings()

BASE_PATH = Path(__file__).parents[1]
ENTRYPOINT_GROUP = "drivers"
ANON_FIELDS = {"COMM", "MOUNT", "PID", "UID", "TAGS", "REMOTE_PATH"}


entry_points = metadata.entry_points()
if sys.version_info >= (3, 10):
    # Use the select method for Python 3.10+
    ENTRYPOINTS = entry_points.select(group=ENTRYPOINT_GROUP)
else:
    # Access the entry points dictionary for earlier versions
    ENTRYPOINTS = entry_points.get(ENTRYPOINT_GROUP, [])

available_drivers = sorted(set([e.name for e in ENTRYPOINTS]))


def validate_args(conf_args=None):
    """
    Validate the arguments provided by the user.
    This function checks that all CLI options specified as command line arguments
    or in the configuration file (if the `-C` option is provided) are valid. It
    ensures that unknown options are not used and raises an exception for any
    invalid arguments.
    """
    conf_keys = []
    if conf_args:
        conf_keys = [ck for ck in flatten_keys(conf_args) if ck not in available_drivers]
    cli_keys = [ck for ck in sys.argv[1:] if ck.startswith("-")]
    all_keys = conf_keys + cli_keys

    all_options = set()
    mgr = ExtensionManager(namespace=ENTRYPOINT_GROUP)
    all_parsers = [conf_parser] + [ext.plugin.parser for ext in mgr.extensions]

    # Collect all options from all parsers
    for parser in all_parsers:
        for action in parser._actions:
            all_options.update(action.option_strings)
    available_keys = {k.replace("-", "_").strip("_") for k in all_options}
    # Check if any unknown options are provided
    for key in all_keys:
        refined_key = key.lstrip("-").replace("-", "_").split("=")[0]
        if refined_key and refined_key not in available_keys:
            raise InvalidArgument(f"Unknown option '{key}'")


class HelpFormatter(argparse.HelpFormatter):
    """
    Custom help formatter for argparse to format help messages with colors and additional information.
    """

    def format_help(self):
        """
        Format the help message to include usage, options, and their descriptions.
        """
        prog = self._prog
        usages = []
        help_text = []
        required_mark = " " + COLORS.intense_red("\u26A0")
        # Helper function to clean up usage strings
        strip = lambda txt: txt.replace(prog, "").replace("[-h]", "").strip("usage:").strip()
        # Gather all parsers and their actions
        all_parsers = [
            ("Configuration Options", conf_parser),
        ]
        # Add extension parsers
        mgr = ExtensionManager(namespace=ENTRYPOINT_GROUP)
        for ext in mgr.extensions:
            all_parsers.append((f"{ext.plugin.__name__} Options", ext.plugin.parser))
        # Collect usage strings and format help text
        for section_name, parser in all_parsers:
            usages.append(strip(
                argparse.HelpFormatter._format_usage(self,None, parser._actions, [], None))
            )
            help_text.append(f"\n{COLORS.intense_blue(section_name)}:")
            max_option_length = max(len(", ".join(action.option_strings)) for action in parser._actions)
            for action in parser._actions:
                options = ", ".join(action.option_strings)
                if "--driver" in options:
                    required = required_mark
                else:
                    required = required_mark if action.required else "  "
                if action.choices:
                    choices = f" {COLORS.yellow('[ choices')}: {', '.join(map(str, action.choices))} {COLORS.yellow(']')}"
                else:
                    choices = ""
                default_text = f" {COLORS.green('[ default')}: {action.default!r} {COLORS.green(']')}" if (action.default is not None and action.default != argparse.SUPPRESS) else ""
                help_section = f"{action.help}{choices}{default_text}"
                help_section = ("\n" + " " * (max_option_length + 5 )).join(help_section.splitlines())
                help_text.append(f"  {options.ljust(max_option_length)}:{required} {help_section}")
        # Construct the final help message
        return f"Usage: {prog} " + " ".join(usages) + f"\n\n({required_mark} - option is required if driver is enabled )" + "\n".join(help_text) + "\n\n"


conf_parser = argparse.ArgumentParser(formatter_class=HelpFormatter)
conf_parser.add_argument(
    '-d', '--driver',
    help="Driver to enable. "
         f"User can specify multiple options.",
    choices=available_drivers, action='append', required=False, default=None
)
conf_parser.add_argument(
    "--debug", action="store_true",
    help="Enable debug prints."
)
conf_parser.add_argument(
    "-i", "--interval", default=5, type=int,
    help="Collection interval, in seconds. How often to read stats from eBPF."
)
conf_parser.add_argument(
    "--sink-batch-size", default=1, type=int,
    help="Number of samples to batch before sending to sinks. "
         "Effective sink interval = interval * sink_batch_size. Defaults to 1 (no batching)."
)
conf_parser.add_argument(
    "-v", "--vaccum", default=600, type=int,
    help="Interval in seconds to remove exited process entries from mount and env maps."
)
conf_parser.add_argument(
    "-e", "--envs", type=maybe_list_parse,
    help="Comma separated list of env vars."
)
conf_parser.add_argument(
    "--ebpf", action="store_true",
    help="Dump BPF program text and exit."
)
conf_parser.add_argument(
    "--squash-pid", default=None,
    help="Deprecated and ignored - use --squash-fields instead."
)
conf_parser.add_argument(
    "--squash-fields", type=maybe_list_parse, default=["PID"],
    help="Comma separated list of fields to exclude from statistics grouping. "
         "Allowed: MOUNT, PID, COMM, TAGS, UID, REMOTE_PATH. Default: PID "
         "(pass empty string or [] to squash no fields)."
)
conf_parser.add_argument(
    "--tag-filter", type=str, choices=("all", "any"), default=None,
    help="Specify how to filter statistics based on tags.\n"
         "- `all`: Requires all specified tag keys to match provided envs.\n"
         "- `any`: Requires at least one of the specified tag keys to match provided env.\n"
)
conf_parser.add_argument(
    "--anon-fields", type=maybe_list_parse,
    help="Comma separated list of fields to anonymize."
         " Field values for such fields becomes '--' for string and 0 for integers/floats."
)
conf_parser.add_argument(
    "--envs-from-vdb-schema", type=maybe_bool_parse, default=False,
    help="Learn environment variables from the VDB schema instead of user input. "
         "The collector identifies columns in the schema with the format 'ENV_<name>'\n"
         " and treats '<name>' as an environment variable. Cannot be used with user-provided envs."
)
conf_parser.add_argument(
    "--mnt-id-segmentation", type=maybe_bool_parse, default=True,
    help="When true (default), read mount IDs from the kernel and resolve mounts via "
         "/proc/<pid>/mountinfo (mnt_id, then sbdev). Attach security_path LSM probes for "
         "inode-only NFS ops. When false, stats and mount resolution use superblock device "
         "id (sbdev) only; security_path probes are not attached."
)
conf_parser.add_argument(
    "--track-lookup-access", type=maybe_bool_parse, default=True,
    help="When true (default), trace nfs_lookup and nfs_do_access. When false, those probes "
         "are not attached. Lookup/access attribution is ambiguous when several NFS mounts "
         "share the same superblock (major:minor); disable if you do not need these counters."
)
conf_parser.add_argument(
    "--counts-map-size", type=int, default=65536,
    help="Max entries in the BPF counts hash map (unique tgid/comm/mount keys per interval). "
         "Raise on busy nodes if batch drain hits "
         "ENOSPC (collector falls back and warns; raise this to avoid dropped keys)."
)
conf_parser.add_argument(
    "--normalize-comm", type=maybe_bool_parse, default=False,
    help="When true, normalize io_uring COMMs: iou-wrk-<pid>/iou-sqp-<pid> become "
         "iou-wrk/iou-sqp before stats are emitted to any sink."
)
conf_parser.add_argument(
    "--export-metrics", type=maybe_list_parse, default=None,
    help="Comma-separated allowlist of STATKEYS to export (e.g. READ_BYTES,WRITE_BYTES,"
         "READ_COUNT). Default: all metrics included."
)
conf_parser.add_argument(
    "--vdb-schema-refresh-interval",
    type=int,
    default=300,  # default is 5 minutes (300 seconds)
    help="Specify how often to re-read the VDB schema, in seconds. "
         "If not provided, the default is 5 minutes (300 seconds)."
)
conf_parser.add_argument(
    "-C", "--cfg", default=None,
    help="Config yaml. When provided it takes precedence over command line arguments."
)


async def _exec():
    """
    Main execution function to set up and run the BPF program and drivers.
    """
    exit_error = None
    stop_event = asyncio.Event()
    args, remaining = conf_parser.parse_known_args()
    cfg_opts = None
    if args.cfg:
        if not os.path.exists(args.cfg):
            raise FileNotFoundError(args.cfg)
        with open(args.cfg) as f:
            cfg_opts = yaml.safe_load(f)
            if cfg_opts:
                args = parse_args_options_from_namespace(namespace=cfg_opts, parser=conf_parser)
                args.driver = sorted(set(available_drivers).intersection(set(cfg_opts.keys())))

    # Validate arguments
    try:
        validate_args(cfg_opts)
    except InvalidArgument as e:
        conf_parser.error(str(e))

    drivers = args.driver
    if not drivers:
        conf_parser.error("No driver specified.")

    # Validate sink_batch_size
    if args.sink_batch_size < 1:
        conf_parser.error("--sink-batch-size must be >= 1.")

    if args.counts_map_size < 1:
        conf_parser.error("--counts-map-size must be >= 1.")

    # Validate mutual dependencies
    if args.tag_filter and not args.envs and not args.envs_from_vdb_schema:
        conf_parser.error("--tag-filter requires --envs or --envs-from-vdb-schema to be specified.")

    if args.envs_from_vdb_schema and args.envs:
        conf_parser.error("--envs-from-vdb-schema and --envs are mutually exclusive.")

    if args.anon_fields:
        invalid_fields = set(args.anon_fields).difference(ANON_FIELDS)
        if invalid_fields:
            conf_parser.error(f"Invalid anonymized fields specified: {', '.join(invalid_fields)}")

    if args.squash_pid is not None:
        logger.warning("--squash-pid is deprecated and ignored; use --squash-fields instead.")

    args.squash_fields = [f for f in (args.squash_fields or []) if f]
    if args.squash_fields:
        invalid_fields = set(args.squash_fields).difference(GROUP_FIELDS)
        if invalid_fields:
            conf_parser.error(f"Invalid squash fields specified: {', '.join(sorted(invalid_fields))}")

    if args.export_metrics:
        try:
            args.export_metrics = resolve_export_metrics(args.export_metrics)
        except ValueError as e:
            conf_parser.error(
                f"Invalid --export-metrics value: {e}. "
                f"Valid names include: {', '.join(sorted(STATKEYS))}"
            )

    logger.info(f"BPF version: {__version__}")
    try:
        collector_version = BASE_PATH.joinpath("version.txt").read_text().strip('\n')
    except:
        collector_version = "0.0+local.dummy"
    logger.info(f"VNFS Collector<{COLORS.intense_blue(collector_version)}> initialization")
    display_options = [
        ("drivers", drivers),
        ("interval", args.interval),
        ("sink-batch-size", args.sink_batch_size),
        ("vaccum", args.vaccum),
        ("envs", args.envs),
        ("ebpf", args.ebpf),
        ("squash-fields", args.squash_fields),
        ("tag-filter", args.tag_filter),
        ("anon-fields", args.anon_fields),
        ("config", args.cfg),
        ("envs-from-vdb-schema", args.envs_from_vdb_schema),
        ("mnt-id-segmentation", args.mnt_id_segmentation),
        ("track-lookup-access", args.track_lookup_access),
        ("counts-map-size", args.counts_map_size),
        ("normalize-comm", args.normalize_comm),
        ("export-metrics", args.export_metrics),
    ]
    if args.envs_from_vdb_schema:
        display_options.append(("vdb-schema-refresh-interval", args.vdb_schema_refresh_interval))

    logger.info(
        f"Configuration options: "
        f"{', '.join(f'{k}={v}' for k, v in display_options)}"
    )
    # read BPF program text
    with BASE_PATH.joinpath("nfsops.c").open() as f:
        bpf_text = f.read()

    mnt_id_segmentation = args.mnt_id_segmentation
    use_mnt_id_bpf = mnt_id_segmentation
    if mnt_id_segmentation:
        try:
            _mnt_delta = vfsmount_to_mnt_id_delta()
        except Exception as e:
            use_mnt_id_bpf = False
            _mnt_delta = 0
            logger.warning(f"Mount-id segmentation requested but disabled in BPF (sbdev only): {e}")
    else:
        _mnt_delta = 0
        use_mnt_id_bpf = False
        logger.info("Mount-id segmentation disabled; using superblock device id only")

    bpf_text = f"#define COUNTS_MAX_ENTRIES {args.counts_map_size}\n" + bpf_text
    if use_mnt_id_bpf:
        bpf_text = (
            f"#define MOUNT_MNT_TO_MNT_ID_DELTA {_mnt_delta}\n"
            "#define MOUNT_MNT_ID_DISABLED 0\n"
        ) + bpf_text
    else:
        bpf_text = (
            "#define MOUNT_MNT_TO_MNT_ID_DELTA 0\n"
            "#define MOUNT_MNT_ID_DISABLED 1\n"
        ) + bpf_text
    debug = args.debug
    if debug:
        logging.basicConfig(level=logging.DEBUG)
    if debug or args.ebpf:
        print(bpf_text)
    if args.ebpf:
        exit()

    bpf = BPF(text=bpf_text)
    use_mnt_id_attribution = mnt_id_segmentation and use_mnt_id_bpf
    mountsMap = MountsMap(mnt_id_segmentation=use_mnt_id_attribution)
    pidEnvMap = PidEnvMap(mounts_map=mountsMap, vaccum_interval=args.vaccum)
    collector = StatsCollector(
        _args=args,
        bpf=bpf,
        pid_env_map=pidEnvMap,
        mounts_map=mountsMap,
        use_mnt_id_attribution=use_mnt_id_attribution,
        track_lookup_access=args.track_lookup_access,
    )
    mgr = NamedExtensionManager(
        namespace=ENTRYPOINT_GROUP,
        invoke_on_load=True,
        names=drivers,
        invoke_kwds=dict(common_args=args)
    )

    def on_exit(sig=None, frame=None):
        """Teardown drivers gracefully on exit"""
        logger.info("Exiting...")
        stop_event.set()

    set_signal_handler(on_exit, asyncio.get_event_loop())

    if cfg_opts:
        setup_coros = mgr.map(lambda e: e.obj.setup(namespace=cfg_opts[e.name]))
    else:
        setup_coros = mgr.map_method("setup", remaining)
    try:
        await asyncio.gather(*setup_coros)
    except InvalidArgument as e:
        exit_error = e
        conf_parser.print_help()
        on_exit()
    except Exception as e:
        exit_error = e
        on_exit()

    if not stop_event.is_set():
        env_tracer = None
        if args.envs_from_vdb_schema or args.envs:
            env_tracer = EnvTracer(_args=args, bpf=bpf, pid_env_map=pidEnvMap)
        MaintenanceScheduler(
            mounts_map=mountsMap,
            pid_env_map=pidEnvMap,
            vaccum_interval=args.vaccum,
            env_tracer=env_tracer,
        ).start()

        # probe needed modules (nfsv4 autoloads nfs)
        subprocess.run(["modprobe", "kheaders"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        subprocess.run(["modprobe", "nfsv4"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        while not stop_event.is_set():
            try:
                collector.attach()
                logger.info("All good! StatsCollector has been attached.")
                break
            except Exception as e:
                if "Failed to attach" in str(e):
                    logger.error(f"{e}. Do you have any mounts?")
                    await await_until_event_or_timeout(timeout=10, stop_event=stop_event)
                    continue
                raise

    samples_batch = []
    samples_collected = 0

    while not stop_event.is_set():
        canceled = await await_until_event_or_timeout(timeout=args.interval, stop_event=stop_event)
        if canceled:
            break

        data = collector.collect_stats(
            interval=args.interval,
            filter_tags=args.envs,
            filter_condition=args.tag_filter,
            anon_fields=args.anon_fields,
            normalize_comm_names=args.normalize_comm,
            export_metrics=args.export_metrics,
        )
        if not data.empty:
            samples_batch.append(data)

        samples_collected += 1
        if samples_collected >= args.sink_batch_size:
            await asyncio.gather(*mgr.map_method("store_samples", samples=samples_batch))
            samples_batch = []
            samples_collected = 0

    # Flush remaining samples on exit
    if samples_batch:
        await asyncio.gather(*mgr.map_method("store_samples", samples=samples_batch))

    await asyncio.gather(*mgr.map_method("teardown"))
    if exit_error:
        logger.error(str(exit_error))

def main():
    return asyncio.run(_exec())
