from pydantic_settings import BaseSettings, SettingsConfigDict

class Setting(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")
    llm_base_url: str
    llm_api_key: str
    llm_model:str
    database_url: str

settings = Setting()

