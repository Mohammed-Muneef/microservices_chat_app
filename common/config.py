"""
Shared configuration module for the real-time chat application.
"""
import os
from typing import Optional
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    # Database Configuration
    DATABASE_URL: str = os.getenv(
        "DATABASE_URL", 
        "postgresql://postgres:password@localhost:5432/realtime_chat"
    )
    
    # Redis Configuration
    REDIS_URL: str = os.getenv("REDIS_URL", "redis://localhost:6379")
    REDIS_DB: int = int(os.getenv("REDIS_DB", "0"))
    
    # RabbitMQ Configuration
    RABBITMQ_URL: str = os.getenv(
        "RABBITMQ_URL", 
        "amqp://guest:guest@localhost:5672/"
    )
    # Use s3 instead of minio for learning purposes
    # MinIO Configuration
    MINIO_ENDPOINT: str = os.getenv("MINIO_ENDPOINT", "localhost:9000")
    MINIO_ACCESS_KEY: str = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY: str = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_SECURE: bool = os.getenv("MINIO_SECURE", "false").lower() == "true"
    
    # JWT Configuration
    JWT_SECRET_KEY: str = os.getenv("JWT_SECRET_KEY", "your-secret-key-change-in-production")
    JWT_ALGORITHM: str = "HS256"
    JWT_ACCESS_TOKEN_EXPIRE_MINUTES: int = 30
    
    # Service Ports
    CHAT_SERVICE_PORT: int = int(os.getenv("CHAT_SERVICE_PORT", "8000"))
    MESSAGE_ROUTER_PORT: int = int(os.getenv("MESSAGE_ROUTER_PORT", "8001"))
    DELIVERY_SERVICE_PORT: int = int(os.getenv("DELIVERY_SERVICE_PORT", "8002"))
    
    # AI Services Configuration
    OPENAI_API_KEY: Optional[str] = os.getenv("OPENAI_API_KEY")

    # Azure AI Content Safety Configuration
    AZURE_CONTENT_MODERATOR_KEY: Optional[str] = os.getenv("AZURE_CONTENT_MODERATOR_KEY")
    print("AZURE_CONTENT_MODERATOR_KEY:", AZURE_CONTENT_MODERATOR_KEY)
    AZURE_CONTENT_MODERATOR_ENDPOINT: Optional[str] = os.getenv("AZURE_CONTENT_MODERATOR_ENDPOINT")
    print("AZURE_CONTENT_MODERATOR_ENDPOINT:", AZURE_CONTENT_MODERATOR_ENDPOINT)

    # Media Configuration
    MAX_FILE_SIZE: int = int(os.getenv("MAX_FILE_SIZE", "10485760"))  # 10MB
    ALLOWED_IMAGE_TYPES: list = ["image/jpeg", "image/png", "image/gif", "image/webp"]
    ALLOWED_AUDIO_TYPES: list = ["audio/mp3", "audio/wav", "audio/ogg", "audio/m4a"]
    
    # Rate Limiting
    RATE_LIMIT_REQUESTS: int = int(os.getenv("RATE_LIMIT_REQUESTS", "100"))
    RATE_LIMIT_WINDOW: int = int(os.getenv("RATE_LIMIT_WINDOW", "3600"))  # 1 hour
    
    class Config:
        env_file = ".env"


# Global settings instance
settings = Settings()
