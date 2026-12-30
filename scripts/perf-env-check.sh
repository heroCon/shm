#!/usr/bin/env bash
# perf-env-check.sh: is this machine fit for a performance comparison, and
# which CPUs should scripts/compare-commits.sh use?
#
# Usage:
#   scripts/perf-env-check.sh [--json] [--sysroot DIR]
#
#   --json         Machine-readable output (compare-commits.sh stores it in
#                  provenance.json).
#   --sysroot DIR  Read DIR/proc and DIR/sys instead of /proc and /sys (tests).
#   -h, --help     Show this help and exit 0.
#
# Environment: CPU, SUB_CPU and ALL_CPUS are checked as they would be used by
# compare-commits.sh. Unset, they take the same defaults: the first and second
# allowed CPU, and all allowed CPUs.
#
# CPU numbers say nothing about the core behind them. Core types, physical
# cores and SMT siblings are always read from sysfs; the recommendation only
# combines distinct physical cores of one type.
#
# Exit codes: 0 report written (warnings do not change it), 3 error.
set -uo pipefail

FORMAT=text
SYSROOT=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --json) FORMAT=json; shift ;;
    --sysroot)
      [[ $# -ge 2 && -d $2 ]] || { echo "perf-env-check: --sysroot requires a directory" >&2; exit 3; }
      SYSROOT=${2%/}; shift 2 ;;
    -h|--help) sed -n '2,/^set -uo/p' "$0" | sed -e '$d' -e 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "perf-env-check: unknown argument: $1" >&2; exit 3 ;;
  esac
done
command -v python3 >/dev/null 2>&1 || { echo "perf-env-check: python3 is required" >&2; exit 3; }

python3 - "$FORMAT" "$SYSROOT" <<'PY'
import collections
import datetime
import glob
import json
import os
import platform
import re
import shutil
import subprocess
import sys

FORMAT, SYSROOT = sys.argv[1:3]

# Concurrently running threads or processes of the multi-threaded benchmarks.
MULTI_THREADED = {"1P1S": 2, "2P2S": 4, "1P4S": 5, "4P4S": 8}
MAX_PARTICIPANTS = max(MULTI_THREADED.values())
HOT_CELSIUS = 80.0
CPU_DIR = "/sys/devices/system/cpu"


def fail(message):
    sys.stderr.write("perf-env-check: ERROR: %s\n" % message)
    sys.exit(3)


def read(path):
    """Stripped file contents, or None (missing, unreadable, offline CPU)."""
    try:
        with open(SYSROOT + path, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read().strip().replace("\0", "")
    except OSError:
        return None


def read_int(path):
    text = read(path)
    return int(text) if text and re.fullmatch(r"-?\d+", text) else None


def find(pattern):
    paths = glob.glob(SYSROOT + pattern)
    return sorted((p[len(SYSROOT):] for p in paths),
                  key=lambda p: [int(t) if t.isdigit() else t for t in re.split(r"(\d+)", p)])


def command(*argv):
    if SYSROOT or not shutil.which(argv[0]):
        return None
    try:
        return subprocess.run(argv, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                              universal_newlines=True, timeout=10).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return None


def parse_list(text):
    cpus = set()
    for part in (text or "").split(","):
        lo, dash, hi = part.strip().partition("-")
        if lo:
            cpus.update(range(int(lo), int(hi if dash else lo) + 1))
    return sorted(cpus)


def join(cpus):
    return ",".join(str(c) for c in cpus)


# --- Collection --------------------------------------------------------------

def cpu_model():
    text = read("/proc/cpuinfo") or ""
    match = re.search(r"^(?:model name|Model|Hardware)\s*:\s*(.+)$", text, re.M)
    if match:
        return match.group(1).strip()
    lscpu = re.search(r"^Model name:\s*(.+)$", command("lscpu") or "", re.M)
    return lscpu.group(1).strip() if lscpu else read("/proc/device-tree/model") or "unknown"


def virtualization():
    detected = command("systemd-detect-virt", "--vm")
    if detected:
        return "bare-metal" if detected == "none" else "vm (%s)" % detected
    if re.search(r"^flags\s*:.*\bhypervisor\b", read("/proc/cpuinfo") or "", re.M):
        return "vm (hypervisor)"
    product = read("/sys/class/dmi/id/product_name") or ""
    if re.search(r"KVM|QEMU|VMware|VirtualBox|Xen|Hyper-V|Virtual Machine|Google|Amazon|Bochs", product):
        return "vm (%s)" % product
    return "unknown"


def describe_cpus(allowed):
    """One record per present CPU, including its core type."""
    p_cores = parse_list(read("/sys/devices/cpu_core/cpus"))
    e_cores = parse_list(read("/sys/devices/cpu_atom/cpus"))
    cpus = []
    for path in find(CPU_DIR + "/cpu[0-9]*"):
        n = int(path.rsplit("cpu", 1)[1])
        siblings = parse_list(read(path + "/topology/thread_siblings_list")) or [n]
        rec = {
            "cpu": n,
            "allowed": n in allowed,
            "online": read_int(path + "/online") != 0,
            "package": read_int(path + "/topology/physical_package_id"),
            "core_id": read_int(path + "/topology/core_id"),
            "thread_siblings": siblings,
            "capacity": read_int(path + "/cpu_capacity"),
            "midr": read(path + "/regs/identification/midr_el1"),
            "governor": read(path + "/cpufreq/scaling_governor"),
        }
        for name in ("scaling_cur_freq", "scaling_min_freq", "scaling_max_freq", "cpuinfo_max_freq"):
            rec[name + "_khz"] = read_int(path + "/cpufreq/" + name)
        # core_type is a comparison key, core_rank orders types from fast to slow.
        if n in p_cores or n in e_cores:
            rec["core_type"], rec["core_rank"] = ("P", 1) if n in p_cores else ("E", 0)
        elif rec["capacity"] is not None:
            rec["core_type"], rec["core_rank"] = "capacity-%d" % rec["capacity"], rec["capacity"]
        elif rec["midr"] and rec["cpuinfo_max_freq_khz"]:
            rec["core_type"] = "midr-%s" % rec["midr"]
            rec["core_rank"] = rec["cpuinfo_max_freq_khz"]
        else:
            rec["core_type"], rec["core_rank"] = "uniform", 0
        cpus.append(rec)
    return cpus, p_cores, e_cores


def irq_summary():
    lines = (read("/proc/interrupts") or "").splitlines()
    if not lines:
        return {"top": [], "per_cpu_total": {}, "affinity": {}}
    header = [int(c[3:]) for c in lines[0].split() if c.startswith("CPU")]
    totals, per_cpu = [], collections.Counter()
    for line in lines[1:]:
        name, _, rest = line.partition(":")
        fields = rest.split()
        counts = [int(x) for x in leading_counts(fields[:len(header)])]
        for cpu, count in zip(header, counts):
            per_cpu[cpu] += count
        totals.append((sum(counts), name.strip(), " ".join(fields[len(counts):])))
    totals.sort(key=lambda t: -t[0])
    affinity = collections.Counter(
        read(p) or "unreadable" for p in find("/proc/irq/[0-9]*/smp_affinity_list"))
    return {
        "top": [{"irq": name, "total": n, "source": source} for n, name, source in totals[:10]],
        "per_cpu_total": {str(c): n for c, n in sorted(per_cpu.items())},
        "affinity": dict(affinity.most_common(20)),  # smp_affinity_list -> number of IRQs
    }


def leading_counts(fields):
    for x in fields:
        if not x.isdigit():
            return
        yield x


def power():
    supplies = []
    for path in find("/sys/class/power_supply/*"):
        supplies.append({
            "name": os.path.basename(path), "type": read(path + "/type"),
            "scope": read(path + "/scope"), "online": read_int(path + "/online"),
            "status": read(path + "/status"),
        })
    system = [s for s in supplies if s["scope"] != "Device"]  # not mice and keyboards
    chargers = [s["online"] for s in system if s["type"] != "Battery" and s["online"] is not None]
    batteries = [s for s in system if s["type"] == "Battery"]
    on_battery = any(s["status"] == "Discharging" for s in batteries) or (
        bool(batteries) and bool(chargers) and not any(chargers))
    return supplies, on_battery


def scheduler():
    out = {}
    for path in (find("/proc/sys/kernel/sched_*") + [
            CPU_DIR + "/isolated", CPU_DIR + "/nohz_full", CPU_DIR + "/smt/active",
            "/sys/kernel/realtime", "/sys/devices/system/clocksource/clocksource0/current_clocksource"]):
        value = read(path)
        if value is not None:
            out[path] = value
    return out


# --- Judgement ---------------------------------------------------------------

def physical_cores(cpus):
    """One CPU per physical core (the lowest-numbered allowed sibling)."""
    cores = {}
    for c in sorted(cpus, key=lambda c: c["cpu"]):
        cores.setdefault(tuple(c["thread_siblings"]), c)
    return list(cores.values())


def recommend(cpus):
    """Distinct physical cores of the fastest type that has at least two."""
    by_type = collections.defaultdict(list)
    for c in physical_cores(cpus):
        by_type[c["core_type"]].append(c)
    notes = []
    ranked = sorted(by_type.values(), key=lambda cores: -max(c["core_rank"] for c in cores))
    if not ranked:
        return {"CPU": None, "SUB_CPU": None, "ALL_CPUS": None, "notes": ["no usable CPU"]}
    chosen = next((cores for cores in ranked if len(cores) >= 2), ranked[0])

    packages = collections.Counter(c["package"] for c in chosen)
    package, size = packages.most_common(1)[0]
    if size >= MAX_PARTICIPANTS:
        chosen = [c for c in chosen if c["package"] == package]
    elif len(packages) > 1:
        notes.append("ALL_CPUS spans %d packages" % len(packages))
    # Most interrupts land on CPU 0 by default, so it is taken last.
    chosen.sort(key=lambda c: (-packages[c["package"]], c["package"] or 0,
                               0 in c["thread_siblings"], c["cpu"]))
    if len(chosen) > MAX_PARTICIPANTS:
        chosen = ([c for c in chosen if 0 not in c["thread_siblings"]])[:MAX_PARTICIPANTS]
    picked = [c["cpu"] for c in chosen]
    if len(picked) < 2:
        notes.append("only one physical core is available: latency cannot be measured properly")
    for name, need in MULTI_THREADED.items():
        if need > len(picked):
            notes.append("%s needs %d CPUs and stays oversubscribed on %d" % (name, need, len(picked)))
    for cores in ranked:
        if cores[0]["core_type"] != chosen[0]["core_type"] and len(cores) > len(picked):
            notes.append("core type %s has more physical cores (%d): %s" % (
                cores[0]["core_type"], len(cores), join(c["cpu"] for c in cores)))
    return {
        "CPU": str(picked[0]), "SUB_CPU": str(picked[min(1, len(picked) - 1)]),
        "ALL_CPUS": join(sorted(picked)), "core_type": chosen[0]["core_type"],
        "physical_cores": len(picked), "notes": notes,
    }


def selection(allowed):
    """CPU, SUB_CPU and ALL_CPUS as compare-commits.sh would use them."""
    raw = {
        "CPU": os.environ.get("CPU") or str(allowed[0]),
        "SUB_CPU": os.environ.get("SUB_CPU") or str(allowed[min(1, len(allowed) - 1)]),
        "ALL_CPUS": os.environ.get("ALL_CPUS") or join(allowed),
    }
    parsed = {}
    for name, text in raw.items():
        try:
            parsed[name] = parse_list(text)
        except ValueError:
            fail("%s=%r is not a CPU list" % (name, text))
        if not parsed[name] or (name != "ALL_CPUS" and len(parsed[name]) != 1):
            fail("%s=%r must name %s" % (name, text, "CPUs" if name == "ALL_CPUS" else "one CPU"))
        outside = [c for c in parsed[name] if c not in allowed]
        if outside:
            fail("%s=%s: CPU %s is not in Cpus_allowed_list (%s)" % (name, text, join(outside), join(allowed)))
    return {"cpu": str(parsed["CPU"][0]), "sub_cpu": str(parsed["SUB_CPU"][0]),
            "all_cpus": join(parsed["ALL_CPUS"]), "all_cpus_count": len(parsed["ALL_CPUS"])}


def judge(doc, by_cpu):
    warnings = []
    sel = doc["selected"]
    pair = [int(sel["cpu"]), int(sel["sub_cpu"])]
    multi = parse_list(sel["all_cpus"])

    if doc["virtualization"].startswith("vm"):
        warnings.append("virtual machine: %s; expect noisy neighbours and hidden topology" % doc["virtualization"])
    if doc["on_battery"]:
        warnings.append("running on battery power")
    used = sorted(set(pair + multi))
    governors = {by_cpu[c]["governor"] for c in used if c in by_cpu} - {None, "performance"}
    if governors:
        warnings.append("cpufreq governor is %s, not performance" % "/".join(sorted(governors)))
    load = doc["loadavg"]
    if load and load[0] > max(1.0, 0.1 * len(doc["cpus"])):
        warnings.append("high load average: %.2f" % load[0])
    hot = [t for t in doc["thermal"] if t["celsius"] >= HOT_CELSIUS]
    if hot:
        warnings.append("high temperature: " + ", ".join("%s %.0f C" % (t["type"], t["celsius"]) for t in hot))

    if pair[0] == pair[1]:
        warnings.append("CPU and SUB_CPU are the same CPU")
    elif pair[1] in by_cpu.get(pair[0], {}).get("thread_siblings", []):
        warnings.append("CPU=%d and SUB_CPU=%d are SMT siblings of one physical core" % tuple(pair))
    shared = [s for s in {tuple(by_cpu[c]["thread_siblings"]) for c in multi if c in by_cpu}
              if len(set(s) & set(multi)) > 1]
    if shared:
        warnings.append("ALL_CPUS=%s contains SMT siblings: %s" % (
            sel["all_cpus"], " ".join("(%s)" % join(s) for s in sorted(shared))))
    for name, group in (("CPU/SUB_CPU", pair), ("ALL_CPUS", multi)):
        types = sorted({by_cpu[c]["core_type"] for c in group if c in by_cpu})
        if len(types) > 1:
            warnings.append("%s mixes core types: %s" % (name, ", ".join(types)))
    for name in doc["oversubscribed"]:
        warnings.append("%s runs %d threads on %d CPUs (oversubscribed)"
                        % (name, MULTI_THREADED[name], len(multi)))
    return warnings


def collect():
    status = read("/proc/self/status") or ""
    match = re.search(r"^Cpus_allowed_list:\s*(\S+)", status, re.M)
    allowed = parse_list(match.group(1)) if match else [0]
    cpus, p_cores, e_cores = describe_cpus(allowed)
    online = {c["cpu"] for c in cpus if c["online"]}
    if cpus:
        allowed = [c for c in allowed if c in online]
    if not allowed:
        fail("no allowed CPU is online")
    supplies, on_battery = power()
    thermal = [{"zone": os.path.basename(p), "type": read(p + "/type") or "?",
                "celsius": read_int(p + "/temp") / 1000.0}
               for p in find("/sys/class/thermal/thermal_zone*") if read_int(p + "/temp") is not None]
    no_turbo, boost = read_int(CPU_DIR + "/intel_pstate/no_turbo"), read_int(CPU_DIR + "/cpufreq/boost")
    turbo = (not no_turbo) if no_turbo is not None else bool(boost) if boost is not None else None
    sel = selection(allowed)
    doc = {
        "timestamp_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hostname": platform.node() or "unknown",
        "kernel": " ".join((platform.system(), platform.release(), platform.machine())),
        "arch": platform.machine() or "unknown",
        "cpu_model": cpu_model(),
        "virtualization": virtualization(),
        "cpus_allowed": match.group(1) if match else "0",
        "cpus_allowed_count": len(allowed),
        "selected": sel,
        "recommended": recommend([c for c in cpus if c["cpu"] in allowed]),
        "oversubscribed": [n for n, need in MULTI_THREADED.items() if need > sel["all_cpus_count"]],
        "p_cores": p_cores,
        "e_cores": e_cores,
        "cpus": cpus,
        "lscpu_e": (command("lscpu", "-e") or "").splitlines(),
        "no_turbo": no_turbo,
        "turbo_enabled": turbo,
        "thermal": thermal,
        "loadavg": [float(x) for x in (read("/proc/loadavg") or "").split()[:3]],
        "power_supply": supplies,
        "on_battery": on_battery,
        "irq": irq_summary(),
        "scheduler": scheduler(),
    }
    doc["warnings"] = judge(doc, {c["cpu"]: c for c in cpus})
    return doc


def print_text(doc):
    def show(label, value):
        print("%-16s %s" % (label + ":", value))

    show("host", "%s, %s" % (doc["hostname"], doc["kernel"]))
    show("cpu", "%s (%s)" % (doc["cpu_model"], doc["virtualization"]))
    show("allowed CPUs", "%s (%d)" % (doc["cpus_allowed"], doc["cpus_allowed_count"]))
    by_type = collections.defaultdict(list)
    for c in doc["cpus"]:
        by_type[c["core_type"]].append(c)
    for name, cpus in by_type.items():
        show("core type", "%s: CPUs %s, %d physical cores" % (
            name, join(c["cpu"] for c in cpus), len(physical_cores(cpus))))
    groups = sorted({tuple(c["thread_siblings"]) for c in doc["cpus"] if len(c["thread_siblings"]) > 1})
    show("SMT siblings", " ".join("(%s)" % join(g) for g in groups) or "none")
    freqs = collections.defaultdict(list)
    for c in doc["cpus"]:
        freqs[tuple("?" if v is None else v for v in (
            c["governor"], c["scaling_min_freq_khz"], c["scaling_max_freq_khz"]))].append(c["cpu"])
    for (governor, low, high), cpus in freqs.items():
        show("cpufreq", "governor %s, %s..%s kHz: CPUs %s" % (governor, low, high, join(cpus)))
    show("turbo", {True: "enabled", False: "disabled", None: "unknown"}[doc["turbo_enabled"]])
    show("power", "battery" if doc["on_battery"] else "mains (or no battery)")
    show("temperature", ", ".join("%s %.0f C" % (t["type"], t["celsius"]) for t in doc["thermal"]) or "unknown")
    show("load average", " ".join("%.2f" % x for x in doc["loadavg"]) or "unknown")
    show("IRQ affinity", ", ".join("%s: %d IRQs" % kv for kv in doc["irq"]["affinity"].items()) or "unknown")
    show("busiest IRQs", ", ".join("%s %s (%d)" % (t["irq"], t["source"], t["total"])
                                   for t in doc["irq"]["top"][:3]) or "unknown")
    sel, rec = doc["selected"], doc["recommended"]
    print()
    show("in effect", "CPU=%s SUB_CPU=%s ALL_CPUS=%s" % (sel["cpu"], sel["sub_cpu"], sel["all_cpus"]))
    for warning in doc["warnings"]:
        print("WARNING: " + warning)
    print()
    if rec["CPU"] is None:
        print("no recommendation: no CPU topology in sysfs")
    else:
        print("recommended (%d distinct physical cores, type %s):" % (rec["physical_cores"], rec["core_type"]))
        print("  CPU=%s SUB_CPU=%s ALL_CPUS=%s" % (rec["CPU"], rec["SUB_CPU"], rec["ALL_CPUS"]))
    for note in rec["notes"]:
        print("  note: " + note)


try:
    document = collect()
    if FORMAT == "json":
        json.dump(document, sys.stdout, indent=2)
        print()
    else:
        print_text(document)
except Exception as exc:  # exit codes 1 and 2 have other meanings in this harness
    fail("%s: %s" % (type(exc).__name__, exc))
PY
