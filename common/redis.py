"""
Redis client and caching utilities for the real-time chat application.
"""
import redis
import json
import asyncio
from typing import Any, Optional, Dict, List
from datetime import timedelta
from common.config import settings


class RedisClient:
    def __init__(self):
        self.redis_client = redis.Redis.from_url(
            settings.REDIS_URL,
            db=settings.REDIS_DB,
            decode_responses=True
        )
    
    def set(self, key: str, value: Any, expire: Optional[int] = None) -> bool:
        """Set a key-value pair in Redis"""
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value)
            return self.redis_client.set(key, value, ex=expire)
        except Exception as e:
            print(f"Redis SET error: {e}")
            return False
    
    def get(self, key: str) -> Optional[Any]:
        """Get a value from Redis"""
        try:
            value = self.redis_client.get(key)
            if value:
                try:
                    return json.loads(value)
                except json.JSONDecodeError:
                    return value
            return None
        except Exception as e:
            print(f"Redis GET error: {e}")
            return None
    
    def delete(self, *keys: str) -> int:
        """Delete keys from Redis"""
        try:
            return self.redis_client.delete(*keys)
        except Exception as e:
            print(f"Redis DELETE error: {e}")
            return 0
    
    def exists(self, key: str) -> bool:
        """Check if key exists in Redis"""
        try:
            return bool(self.redis_client.exists(key))
        except Exception as e:
            print(f"Redis EXISTS error: {e}")
            return False
    
    def expire(self, key: str, time: int) -> bool:
        """Set expiration time for a key"""
        try:
            return self.redis_client.expire(key, time)
        except Exception as e:
            print(f"Redis EXPIRE error: {e}")
            return False
    
    def incr(self, key: str, amount: int = 1) -> Optional[int]:
        """Increment a key's value"""
        try:
            return self.redis_client.incr(key, amount)
        except Exception as e:
            print(f"Redis INCR error: {e}")
            return None
    
    def decr(self, key: str, amount: int = 1) -> Optional[int]:
        """Decrement a key's value"""
        try:
            return self.redis_client.decr(key, amount)
        except Exception as e:
            print(f"Redis DECR error: {e}")
            return None
    
    # List operations
    def lpush(self, key: str, *values: Any) -> Optional[int]:
        """Push values to the left of a list"""
        try:
            serialized_values = []
            for value in values:
                if isinstance(value, (dict, list)):
                    serialized_values.append(json.dumps(value))
                else:
                    serialized_values.append(str(value))
            return self.redis_client.lpush(key, *serialized_values)
        except Exception as e:
            print(f"Redis LPUSH error: {e}")
            return None
    
    def rpush(self, key: str, *values: Any) -> Optional[int]:
        """Push values to the right of a list"""
        try:
            serialized_values = []
            for value in values:
                if isinstance(value, (dict, list)):
                    serialized_values.append(json.dumps(value))
                else:
                    serialized_values.append(str(value))
            return self.redis_client.rpush(key, *serialized_values)
        except Exception as e:
            print(f"Redis RPUSH error: {e}")
            return None
    
    def lrange(self, key: str, start: int = 0, end: int = -1) -> List[Any]:
        """Get a range of elements from a list"""
        try:
            values = self.redis_client.lrange(key, start, end)
            result = []
            for value in values:
                try:
                    result.append(json.loads(value))
                except json.JSONDecodeError:
                    result.append(value)
            return result
        except Exception as e:
            print(f"Redis LRANGE error: {e}")
            return []
    
    # Set operations
    def sadd(self, key: str, *values: Any) -> Optional[int]:
        """Add values to a set"""
        try:
            return self.redis_client.sadd(key, *values)
        except Exception as e:
            print(f"Redis SADD error: {e}")
            return None
    
    def srem(self, key: str, *values: Any) -> Optional[int]:
        """Remove values from a set"""
        try:
            return self.redis_client.srem(key, *values)
        except Exception as e:
            print(f"Redis SREM error: {e}")
            return None
    
    def smembers(self, key: str) -> set:
        """Get all members of a set"""
        try:
            return self.redis_client.smembers(key)
        except Exception as e:
            print(f"Redis SMEMBERS error: {e}")
            return set()
    
    def sismember(self, key: str, value: Any) -> bool:
        """Check if value is a member of a set"""
        try:
            return self.redis_client.sismember(key, value)
        except Exception as e:
            print(f"Redis SISMEMBER error: {e}")
            return False
    
    # Hash operations
    def hset(self, key: str, field: str, value: Any) -> Optional[int]:
        """Set field in a hash"""
        try:
            if isinstance(value, (dict, list)):
                value = json.dumps(value)
            return self.redis_client.hset(key, field, value)
        except Exception as e:
            print(f"Redis HSET error: {e}")
            return None
    
    def hget(self, key: str, field: str) -> Optional[Any]:
        """Get field from a hash"""
        try:
            value = self.redis_client.hget(key, field)
            if value:
                try:
                    return json.loads(value)
                except json.JSONDecodeError:
                    return value
            return None
        except Exception as e:
            print(f"Redis HGET error: {e}")
            return None
    
    def hgetall(self, key: str) -> Dict[str, Any]:
        """Get all fields from a hash"""
        try:
            hash_data = self.redis_client.hgetall(key)
            result = {}
            for field, value in hash_data.items():
                try:
                    result[field] = json.loads(value)
                except json.JSONDecodeError:
                    result[field] = value
            return result
        except Exception as e:
            print(f"Redis HGETALL error: {e}")
            return {}
    
    def hdel(self, key: str, *fields: str) -> Optional[int]:
        """Delete fields from a hash"""
        try:
            return self.redis_client.hdel(key, *fields)
        except Exception as e:
            print(f"Redis HDEL error: {e}")
            return None
    
    # Pub/Sub operations
    def publish(self, channel: str, message: Any) -> Optional[int]:
        """Publish a message to a channel"""
        try:
            if isinstance(message, (dict, list)):
                message = json.dumps(message)
            return self.redis_client.publish(channel, message)
        except Exception as e:
            print(f"Redis PUBLISH error: {e}")
            return None
    
    def ping(self) -> bool:
        """Check Redis connection"""
        try:
            return self.redis_client.ping()
        except Exception as e:
            print(f"Redis PING error: {e}")
            return False


# Chat-specific cache utilities
class ChatCache:
    def __init__(self, redis_client: RedisClient):
        self.redis = redis_client
    
    def cache_user_online_status(self, user_id: int, is_online: bool, expire: int = 300):
        """Cache user online status"""
        key = f"user:online:{user_id}"
        self.redis.set(key, is_online, expire)
    
    def get_user_online_status(self, user_id: int) -> bool:
        """Get user online status from cache"""
        key = f"user:online:{user_id}"
        status = self.redis.get(key)
        return bool(status) if status is not None else False
    
    def cache_active_chat_users(self, chat_id: int, user_ids: List[int]):
        """Cache active users in a chat"""
        key = f"chat:active_users:{chat_id}"
        self.redis.sadd(key, *user_ids)
        self.redis.expire(key, 3600)  # 1 hour
    
    def get_active_chat_users(self, chat_id: int) -> set:
        """Get active users in a chat"""
        key = f"chat:active_users:{chat_id}"
        return self.redis.smembers(key)
    
    def add_user_to_chat(self, chat_id: int, user_id: int):
        """Add user to active chat users"""
        key = f"chat:active_users:{chat_id}"
        self.redis.sadd(key, user_id)
    
    def remove_user_from_chat(self, chat_id: int, user_id: int):
        """Remove user from active chat users"""
        key = f"chat:active_users:{chat_id}"
        self.redis.srem(key, user_id)
    
    def cache_recent_messages(self, chat_id: int, messages: List[Dict], limit: int = 50):
        """Cache recent messages for a chat"""
        key = f"chat:messages:{chat_id}"
        self.redis.delete(key)  # Clear existing
        for message in messages[-limit:]:  # Keep only recent messages
            self.redis.rpush(key, message)
        self.redis.expire(key, 3600)  # 1 hour
    
    def get_recent_messages(self, chat_id: int, limit: int = 50) -> List[Dict]:
        """Get recent messages from cache"""
        key = f"chat:messages:{chat_id}"
        return self.redis.lrange(key, -limit, -1)
    
    def add_message_to_cache(self, chat_id: int, message: Dict):
        """Add a new message to cache"""
        key = f"chat:messages:{chat_id}"
        self.redis.rpush(key, message)
        # Keep only last 50 messages
        self.redis.ltrim(key, -50, -1)
    
    def cache_user_typing(self, chat_id: int, user_id: int, expire: int = 10):
        """Cache user typing status"""
        key = f"chat:typing:{chat_id}:{user_id}"
        self.redis.set(key, True, expire)
    
    def get_typing_users(self, chat_id: int) -> List[int]:
        """Get users currently typing in a chat"""
        pattern = f"chat:typing:{chat_id}:*"
        keys = self.redis.redis_client.keys(pattern)
        return [int(key.split(":")[-1]) for key in keys if self.redis.get(key)]


# Global Redis instances
redis_client = RedisClient()
chat_cache = ChatCache(redis_client)
