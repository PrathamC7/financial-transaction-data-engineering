from __future__ import annotations
import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

@dataclass
class Settings :
    bootstrap_servers : str
    topic_name : str
    transactions_per_second : str
    fraud_percentage : str
    total_customers : str 
    total_merchants : str 
    random_seed : int 
    base_dir : Path

# check = Settings("hello", "hello", "what", "%@23", "53", "432", "42", Path("./"))
# print(check)

def load_settings(base_dir : Path | str | None = None) -> Settings :
    """load applciation settings from environment and `.env` file"""
    
    root = Path(base_dir) if base_dir else Path(__file__).resolve().parent
    env_path = root / ".env"
    load_dotenv(env_path, override=False)
    
    settings = Settings(
        bootstrap_servers=os.getenv("BOOTSTRAP_SERVERS", "localhost:9092").strip(),
        topic_name=os.getenv("TOPIC_NAME", "transactions").strip(),
        transactions_per_second=int(os.getenv("TRANSACTIONS_PER_SECOND", "5")),
        fraud_percentage=float(os.getenv("FRAUD_PERCENTAGE", "0.08")),
        total_customers= int(os.getenv("TOTAL_CUSTOMERS", "1000")),
        total_merchants=int(os.getenv("TOTAL_MERCHANTS", "200")),
        random_seed=int(os.getenv("RANDOM_SEED", "42")),
        base_dir=root
        
    )
    validate_settings(settings)
    return settings

def validate_settings(settings: Settings) -> None:

    if not settings.bootstrap_servers:
        raise ValueError("BOOTSTRAP_SERVERS cannot be empty")

    if not settings.topic_name:
        raise ValueError("TOPIC_NAME cannot be empty")

    if settings.transactions_per_second <= 0:
        raise ValueError("TRANSACTIONS_PER_SECOND must be positive")

    if not 0 <= settings.fraud_percentage <= 1:
        raise ValueError("FRAUD_PERCENTAGE must be between 0 and 1")

    if settings.total_customers <= 0:
        raise ValueError("TOTAL_CUSTOMERS must be positive")
print(load_settings())
