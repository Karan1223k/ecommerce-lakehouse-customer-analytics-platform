"""Check that the Databricks host and token in .env work."""

from databricks.sdk import WorkspaceClient

from ecom_lakehouse.common.config import require


def main() -> None:
    w = WorkspaceClient(host=require("DATABRICKS_HOST"), token=require("DATABRICKS_TOKEN"))
    me = w.current_user.me()
    print(f"Connected to Databricks as {me.user_name}")
    catalogs = [c.name for c in w.catalogs.list()]
    print(f"Catalogs visible: {', '.join(catalogs) or '(none)'}")


if __name__ == "__main__":
    main()
