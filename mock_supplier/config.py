from pydantic_settings import BaseSettings, SettingsConfigDict


class SupplierSettings(BaseSettings):
    """Configuration for mock_supplier service (port 8001)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    supplier_database_url: str = (
        "postgresql://supplier_app:supplier_app_dev@127.0.0.1:5432/agent_tx_guard"
    )
    supplier_admin_token: str = "admin-dev-token"
    chaos_seed: str = "agent-tx-guard-v1"
    chaos_allow_header_override: bool = False
    preview_ttl_seconds: int = 300
    default_run_id: str = "demo"
