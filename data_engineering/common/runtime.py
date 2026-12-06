import os

from data_engineering.common.paths import JAVA_HOME_DEFAULT, ROOT


def configure_process_env() -> None:
    """Point PySpark at Temurin 17 and the project virtualenv.

    ``/usr/bin/java`` on this Mac is a stub that fails when JAVA_HOME is unset.
    An existing JAVA_HOME is left unchanged.
    """
    if not os.environ.get("JAVA_HOME"):
        os.environ["JAVA_HOME"] = str(JAVA_HOME_DEFAULT)
        os.environ["PATH"] = (
            str(JAVA_HOME_DEFAULT / "bin")
            + os.pathsep
            + os.environ.get("PATH", "")
        )
    python = ROOT / ".venv" / "bin" / "python"
    if python.is_file():
        os.environ.setdefault("PYSPARK_PYTHON", str(python))
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", str(python))
