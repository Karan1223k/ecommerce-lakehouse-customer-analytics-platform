"""Deploy code to the Databricks workspace and create or update the jobs.

- src/ecom_lakehouse/**.py  -> workspace files    <root>/src/ecom_lakehouse/...
- databricks/notebooks/*.py -> notebooks          <root>/notebooks/...
- databricks/jobs/*.json    -> jobs (created, or reset if a job with that name exists)

<root> is /Workspace/Users/<you>/ecom-lakehouse. Safe to rerun.
"""

import io
import json

from databricks.sdk.service.jobs import JobSettings
from databricks.sdk.service.workspace import ImportFormat, Language

from ecom_lakehouse.common.config import PROJECT_ROOT
from ecom_lakehouse.common.databricks import client


def workspace_root(w) -> str:
    return f"/Workspace/Users/{w.current_user.me().user_name}/ecom-lakehouse"


def upload(w, path: str, content: bytes, notebook: bool) -> None:
    w.workspace.mkdirs(path.rsplit("/", 1)[0])
    if notebook:
        w.workspace.upload(
            path, io.BytesIO(content), format=ImportFormat.SOURCE,
            language=Language.PYTHON, overwrite=True,
        )
    else:
        w.workspace.upload(path, io.BytesIO(content), format=ImportFormat.RAW, overwrite=True)


def deploy_code(w, root: str) -> None:
    src = PROJECT_ROOT / "src"
    files = sorted(p for p in src.rglob("*.py") if "__pycache__" not in p.parts)
    for p in files:
        upload(w, f"{root}/src/{p.relative_to(src).as_posix()}", p.read_bytes(), notebook=False)
    print(f"Uploaded {len(files)} source files")

    notebooks = sorted((PROJECT_ROOT / "databricks" / "notebooks").glob("*.py"))
    for p in notebooks:
        upload(w, f"{root}/notebooks/{p.stem}", p.read_bytes(), notebook=True)
    print(f"Uploaded {len(notebooks)} notebooks")


def deploy_jobs(w, root: str) -> dict[str, int]:
    existing = {j.settings.name: j.job_id for j in w.jobs.list()}
    ids = {}
    for p in sorted((PROJECT_ROOT / "databricks" / "jobs").glob("*.json")):
        spec = json.loads(p.read_text().replace("{{repo_root}}", root))
        settings = JobSettings.from_dict(spec)
        if spec["name"] in existing:
            job_id = existing[spec["name"]]
            w.jobs.reset(job_id=job_id, new_settings=settings)
            print(f"Updated job {spec['name']} ({job_id})")
        else:
            job_id = w.jobs.create(**{k: getattr(settings, k) for k in spec}).job_id
            print(f"Created job {spec['name']} ({job_id})")
        ids[spec["name"]] = job_id
    return ids


def main() -> None:
    w = client()
    root = workspace_root(w)
    deploy_code(w, root)
    deploy_jobs(w, root)


if __name__ == "__main__":
    main()
