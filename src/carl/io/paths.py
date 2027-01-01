"""Centralized platform-specific locations for Carl's local state."""

from pathlib import Path

from platformdirs import PlatformDirs
from pydantic import field_validator

from carl.core.models import StrictModel


class CarlDirectories(StrictModel):
    config: Path
    data: Path
    cache: Path
    state: Path
    runtime: Path

    @field_validator("config", "data", "cache", "state", "runtime")
    @classmethod
    def require_absolute(cls, value: Path) -> Path:
        if not value.is_absolute():
            raise ValueError("Carl directories must be absolute")
        return value

    @property
    def configuration_file(self) -> Path:
        return self.config / "config.toml"

    @property
    def database_file(self) -> Path:
        return self.data / "carl.sqlite3"

    @property
    def image_directory(self) -> Path:
        return self.data / "images"

    @property
    def mcp_error_log_file(self) -> Path:
        return self.state / "mcp-errors.jsonl"

    @property
    def worker_error_log_file(self) -> Path:
        return self.state / "worker-errors.jsonl"

    @property
    def proton_configuration_directory(self) -> Path:
        return self.config / "private" / "proton"

    @property
    def decodo_credential_directory(self) -> Path:
        return self.config / "private" / "decodo"

    @property
    def openrouteservice_credential_directory(self) -> Path:
        return self.config / "private" / "openrouteservice"

    @property
    def routing_cache_file(self) -> Path:
        return self.cache / "routing" / "estimates.sqlite3"

    @property
    def session_pool_file(self) -> Path:
        return self.state / "sessions" / "pool.sqlite3"

    @property
    def travel_data_directory(self) -> Path:
        return self.data / "routing"

    @property
    def travel_data_state_directory(self) -> Path:
        return self.state / "travel-data"

    @property
    def mullvad_configuration_directory(self) -> Path:
        return self.config / "private" / "mullvad"

    @property
    def wireproxy_runtime_directory(self) -> Path:
        return self.runtime / "wireproxy"


def user_directories() -> CarlDirectories:
    locations = PlatformDirs(appname="carl", appauthor=False)
    return CarlDirectories(
        config=locations.user_config_path,
        data=locations.user_data_path,
        cache=locations.user_cache_path,
        state=locations.user_state_path,
        runtime=locations.user_runtime_path,
    )
