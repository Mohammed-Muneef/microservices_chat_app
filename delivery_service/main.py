"""
Delivery Service for handling message persistence to Redis and PostgreSQL
"""
import asyncio
import json
import sys
import os
from typing import Dict, Any
from datetime import datetime

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.config import settings
from common.rabbitmq import RabbitMQClient
from common.redis import redis_client, chat_cache
from common.db import get_db_session, Message, Chat, User


class DeliveryService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.redis = redis_client
        self.running = False
        
    def start(self):
        """Start the delivery service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Delivery Service started")
        
        # Set up message handlers
        self.setup_message_handlers()
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Delivery Service...")
            self.stop()
    
    def stop(self):
        """Stop the delivery service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Delivery Service stopped")
    
    def setup_message_handlers(self):
        """Set up message handlers for different queues"""
        
        # Handler for Redis delivery
        self.rabbitmq.consume_messages(
            'delivery.redis',
            self.handle_redis_delivery
        )
        
        # Handler for database delivery
        self.rabbitmq.consume_messages(
            'delivery.database',
            self.handle_database_delivery
        )
    
    def handle_redis_delivery(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle Redis cache operations"""
        try:
            action = message_data.get('action', 'new')
            
            if action == 'new' or action is None:
                # Cache new message
                chat_id = message_data.get('chat_id')
                if chat_id:
                    chat_cache.add_message_to_cache(chat_id, message_data)
                    print(f"Cached new message {message_data.get('id')} in Redis")
            
            elif action == 'edit':
                # Update cached message
                message_data_to_cache = message_data.get('message_data', {})
                chat_id = message_data_to_cache.get('chat_id')
                if chat_id:
                    # Remove old message and add updated one
                    # This is a simplified approach; in production, you might want more sophisticated cache update
                    chat_cache.add_message_to_cache(chat_id, message_data_to_cache)
                    print(f"Updated cached message {message_data_to_cache.get('id')} in Redis")
            
            elif action == 'delete':
                # Remove from cache
                chat_id = message_data.get('chat_id')
                message_id = message_data.get('message_id')
                # For simplicity, we'll just let the cache expire naturally
                # In production, you might want to implement cache invalidation
                print(f"Marked message {message_id} for cache removal")
            
            # Update online user status and chat activity
            if 'sender_id' in message_data:
                sender_id = message_data['sender_id']
                chat_id = message_data.get('chat_id')
                
                # Update user online status
                chat_cache.cache_user_online_status(sender_id, True)
                
                # Add user to active chat users
                if chat_id:
                    chat_cache.add_user_to_chat(chat_id, sender_id)
            
            return True
            
        except Exception as e:
            print(f"Error handling Redis delivery: {e}")
            return False
    
    def handle_database_delivery(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle database persistence operations"""
        try:
            action = message_data.get('action', 'new')
            
            with get_db_session() as db:
                if action == 'new' or action is None:
                    # This is handled by the chat service directly
                    # But we can add additional database operations here if needed
                    print(f"Database delivery for new message {message_data.get('id')}")
                
                elif action == 'edit':
                    # Update message in database
                    message_id = message_data.get('message_id')
                    new_content = message_data.get('new_content')
                    edited_at = message_data.get('edited_at')
                    
                    message = db.query(Message).filter(Message.id == message_id).first()
                    if message:
                        message.content = new_content
                        message.is_edited = True
                        if edited_at:
                            message.edited_at = datetime.fromisoformat(edited_at)
                        else:
                            message.edited_at = datetime.utcnow()
                        
                        db.commit()
                        print(f"Updated message {message_id} in database")
                
                elif action == 'delete':
                    # Soft delete message in database
                    message_id = message_data.get('message_id')
                    deleted_at = message_data.get('deleted_at')
                    
                    message = db.query(Message).filter(Message.id == message_id).first()
                    if message:
                        message.is_deleted = True
                        if deleted_at:
                            message.edited_at = datetime.fromisoformat(deleted_at)
                        else:
                            message.edited_at = datetime.utcnow()
                        
                        db.commit()
                        print(f"Soft deleted message {message_id} in database")
            
            return True
            
        except Exception as e:
            print(f"Error handling database delivery: {e}")
            return False


class NotificationService:
    """Handle push notifications and real-time updates"""
    
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.redis = redis_client
        
    def start(self):
        """Start the notification service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ for notifications")
            return
        
        print("Notification Service started")
        
        # Set up notification handlers
        self.rabbitmq.consume_messages(
            'notifications.push',
            self.handle_push_notification
        )
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Notification Service...")
            self.rabbitmq.stop_consuming()
            self.rabbitmq.disconnect()
    
    def handle_push_notification(self, notification_data: Dict[str, Any], method, properties) -> bool:
        """Handle push notifications"""
        try:
            notification_type = notification_data.get('type')
            
            if notification_type == 'new_message':
                chat_id = notification_data.get('chat_id')
                sender_id = notification_data.get('sender_id')
                message_preview = notification_data.get('message_preview', '')
                
                # Get chat participants (excluding sender)
                with get_db_session() as db:
                    from common.db import ChatParticipant
                    participants = db.query(ChatParticipant).filter(
                        ChatParticipant.chat_id == chat_id,
                        ChatParticipant.user_id != sender_id
                    ).all()
                    
                    for participant in participants:
                        # Check if user is online
                        is_online = chat_cache.get_user_online_status(participant.user_id)
                        
                        if not is_online:
                            # Queue push notification for offline users
                            self.queue_push_notification(
                                participant.user_id,
                                {
                                    'title': 'New Message',
                                    'body': message_preview,
                                    'chat_id': chat_id,
                                    'type': 'message'
                                }
                            )
                        
                        print(f"Queued notification for user {participant.user_id}")
            
            return True
            
        except Exception as e:
            print(f"Error handling push notification: {e}")
            return False
    
    def queue_push_notification(self, user_id: int, notification_data: Dict[str, Any]):
        """Queue push notification for later delivery"""
        # Store notification in Redis for push notification service to pick up
        notification_key = f"notifications:user:{user_id}"
        self.redis.lpush(notification_key, notification_data)
        self.redis.expire(notification_key, 86400)  # 24 hours
        
        print(f"Queued push notification for user {user_id}")


class MessageAnalyticsService:
    """Handle message analytics and metrics"""
    
    def __init__(self):
        self.redis = redis_client
    
    def track_message_metrics(self, message_data: Dict[str, Any]):
        """Track message metrics"""
        try:
            chat_id = message_data.get('chat_id')
            sender_id = message_data.get('sender_id')
            message_type = message_data.get('message_type', 'text')
            
            # Daily message count
            today = datetime.now().strftime('%Y-%m-%d')
            self.redis.incr(f"metrics:messages:daily:{today}")
            self.redis.incr(f"metrics:messages:chat:{chat_id}:daily:{today}")
            self.redis.incr(f"metrics:messages:user:{sender_id}:daily:{today}")
            
            # Message type metrics
            self.redis.incr(f"metrics:message_types:{message_type}:daily:{today}")
            
            # Set expiration for daily metrics (30 days)
            self.redis.expire(f"metrics:messages:daily:{today}", 2592000)
            self.redis.expire(f"metrics:messages:chat:{chat_id}:daily:{today}", 2592000)
            self.redis.expire(f"metrics:messages:user:{sender_id}:daily:{today}", 2592000)
            self.redis.expire(f"metrics:message_types:{message_type}:daily:{today}", 2592000)
            
            print(f"Tracked metrics for message {message_data.get('id')}")
            
        except Exception as e:
            print(f"Error tracking message metrics: {e}")


def main():
    """Main entry point for the delivery service"""
    print("Starting Delivery Service...")
    
    delivery_service = DeliveryService()
    
    try:
        delivery_service.start()
    except KeyboardInterrupt:
        print("\nShutting down Delivery Service...")
        delivery_service.stop()


if __name__ == "__main__":
    main()
