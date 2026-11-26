#!/usr/bin/env python3

import json
import shlex
import subprocess
import tarfile
from pathlib import Path

SIF = "/project/ldv/Share/timo_test_lilf/container/FLoCs-LBAamd3-261026.simg"
TIME = "72:00:00"
CPUS = "8"

HERE = Path(__file__).resolve().parent
REPO = HERE.parent


def render(template, **values):
    text = template.read_text()
    for key, value in values.items():
        text = text.replace(f"@{key}@", str(value))
    return text


def find_ms(path):
    if path.is_dir() and path.name.endswith(".MS"):
        return [path]
    return sorted(p for p in path.rglob("*.MS") if p.is_dir())


def stage(data, workdir):
    input_dir = workdir / "input" / "cal"
    input_dir.mkdir(parents=True, exist_ok=True)
    sources = []

    for raw in data:
        src = Path(raw).expanduser().resolve()
        if src.is_file():
            dest = workdir / "input" / "extracted" / src.name
            dest.mkdir(parents=True, exist_ok=True)
            with tarfile.open(src) as tar:
                tar.extractall(dest)
            ms_dirs = find_ms(dest)
        else:
            ms_dirs = find_ms(src)

        for ms in ms_dirs:
            link = input_dir / ms.name
            if not link.exists():
                link.symlink_to(ms)
            sources.append(ms)

    return input_dir, sources


def main():
    job = json.loads(Path("input.json").read_text())
    sas_id = str(job["output_sas_id"])

    workdir = Path.cwd() / sas_id
    workdir.mkdir(parents=True, exist_ok=True)

    input_dir, sources = stage(job["data"], workdir)

    config_path = workdir / "lilf.config"
    config_path.write_text(
        render(
            HERE / "presets" / "calibrator.lilf.config.in",
            OUTPUT_SAS_ID=sas_id,
            WORKDIR=workdir,
            INPUT_DIR=input_dir,
        )
    )

    inner = (
        f"cd {shlex.quote(str(workdir))} && "
        f"export PYTHONPATH={shlex.quote(str(REPO))}:${{PYTHONPATH:-}} && "
        f"export PATH={shlex.quote(str(REPO / 'scripts'))}:${{PATH:-}} && "
        f"export HDF5_USE_FILE_LOCKING=FALSE && "
        f"python3 {shlex.quote(str(REPO / 'PiLL.py'))} "
        f"{shlex.quote(str(config_path))}"
    )

    binds = [REPO, workdir, *sources]
    bind_string = ",".join(
        f"{path}:{path}" for path in dict.fromkeys(str(p) for p in binds)
    )

    slurm_path = workdir / "run_pill.slurm"
    slurm_path.write_text(
        render(
            HERE / "slurm" / "pill.slurm.in",
            JOB_NAME=f"pill_{sas_id}",
            WORKDIR=workdir,
            TIME=TIME,
            CPUS=CPUS,
            PARTITION_LINE="",
            ACCOUNT_LINE="",
            BINDS=bind_string,
            SIF=SIF,
            INNER_CMD=shlex.quote(inner),
        )
    )
    slurm_path.chmod(0o755)

    subprocess.run(["sbatch", str(slurm_path)], check=True)


if __name__ == "__main__":
    main()
