"""
Message Router Service for handling message routing via RabbitMQ
"""
import asyncio
import json
import sys
import os
from typing import Dict, Any

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.config import settings
from common.rabbitmq import RabbitMQClient, message_router
from common.redis import redis_client


class MessageRouterService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
    def start(self):
        """Start the message router service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Message Router Service started")
        
        # Set up message handlers
        self.setup_message_handlers()
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Message Router Service...")
            self.stop()
    
    def stop(self):
        """Stop the message router service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Message Router Service stopped")
    
    def setup_message_handlers(self):
        """Set up message handlers for different queues"""
        
        # Handler for new messages
        self.rabbitmq.consume_messages(
            'chat.new_message',
            self.handle_new_message
        )
        
        # Handler for message edits
        self.rabbitmq.consume_messages(
            'chat.edit_message',
            self.handle_edit_message
        )
        
        # Handler for message deletions
        self.rabbitmq.consume_messages(
            'chat.delete_message',
            self.handle_delete_message
        )
    
    def handle_new_message(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle new message routing"""
        try:
            print(f"Routing new message: {message_data.get('id')}")
            
            # Route to delivery service for Redis caching
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.redis',
                message_data
            )
            
            # Route to delivery service for database persistence
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.database',
                message_data
            )
            
            # Route to AI services for text messages
            if message_data.get('message_type') == 'text':
                # Content moderation
                self.rabbitmq.publish_message(
                    'ai.processing',
                    'ai.moderate',
                    {
                        'message_id': message_data.get('id'),
                        'content': message_data.get('content'),
                        'chat_id': message_data.get('chat_id'),
                        'sender_id': message_data.get('sender_id')
                    }
                )
                
                # Sentiment analysis
                self.rabbitmq.publish_message(
                    'ai.processing',
                    'ai.sentiment',
                    {
                        'message_id': message_data.get('id'),
                        'content': message_data.get('content'),
                        'chat_id': message_data.get('chat_id')
                    }
                )
                
                # Smart reply generation
                self.rabbitmq.publish_message(
                    'ai.processing',
                    'ai.smart_reply',
                    {
                        'message_id': message_data.get('id'),
                        'content': message_data.get('content'),
                        'chat_id': message_data.get('chat_id'),
                        'sender_id': message_data.get('sender_id')
                    }
                )
            
            # Route to media services for media messages
            elif message_data.get('message_type') in ['image', 'audio']:
                self.rabbitmq.publish_message(
                    'media.processing',
                    f"media.{message_data.get('message_type')}",
                    {
                        'message_id': message_data.get('id'),
                        'media_url': message_data.get('media_url'),
                        'chat_id': message_data.get('chat_id'),
                        'sender_id': message_data.get('sender_id')
                    }
                )
            
            # Send notification
            self.rabbitmq.publish_message(
                'notifications',
                'notify.message',
                {
                    'type': 'new_message',
                    'chat_id': message_data.get('chat_id'),
                    'sender_id': message_data.get('sender_id'),
                    'message_preview': message_data.get('content', '')[:50]
                }
            )
            
            print(f"Successfully routed message {message_data.get('id')}")
            return True
            
        except Exception as e:
            print(f"Error routing new message: {e}")
            return False
    
    def handle_edit_message(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle message edit routing"""
        try:
            print(f"Routing message edit: {message_data.get('id')}")
            
            # Route to delivery service for database update
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.database',
                {
                    'action': 'edit',
                    'message_id': message_data.get('id'),
                    'new_content': message_data.get('content'),
                    'edited_at': message_data.get('edited_at')
                }
            )
            
            # Route to delivery service for Redis cache update
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.redis',
                {
                    'action': 'edit',
                    'message_data': message_data
                }
            )
            
            # Re-run moderation if content changed
            if message_data.get('message_type') == 'text':
                self.rabbitmq.publish_message(
                    'ai.processing',
                    'ai.moderate',
                    {
                        'message_id': message_data.get('id'),
                        'content': message_data.get('content'),
                        'chat_id': message_data.get('chat_id'),
                        'action': 'recheck'
                    }
                )
            
            print(f"Successfully routed message edit {message_data.get('id')}")
            return True
            
        except Exception as e:
            print(f"Error routing message edit: {e}")
            return False
    
    def handle_delete_message(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle message deletion routing"""
        try:
            print(f"Routing message deletion: {message_data.get('id')}")
            
            # Route to delivery service for database soft delete
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.database',
                {
                    'action': 'delete',
                    'message_id': message_data.get('id'),
                    'deleted_at': message_data.get('deleted_at')
                }
            )
            
            # Route to delivery service for Redis cache removal
            self.rabbitmq.publish_message(
                'chat.messages',
                'delivery.redis',
                {
                    'action': 'delete',
                    'message_id': message_data.get('id'),
                    'chat_id': message_data.get('chat_id')
                }
            )
            
            print(f"Successfully routed message deletion {message_data.get('id')}")
            return True
            
        except Exception as e:
            print(f"Error routing message deletion: {e}")
            return False


class MessageProcessor:
    """Process messages and route them to appropriate services"""
    
    def __init__(self):
        self.redis = redis_client
    
    def process_ai_result(self, service_type: str, result_data: Dict[str, Any]):
        """Process AI service results"""
        try:
            message_id = result_data.get('message_id')
            
            if service_type == 'moderation':
                # Handle moderation result
                if result_data.get('is_flagged'):
                    print(f"Message {message_id} flagged for: {result_data.get('reason')}")
                    # Store moderation result
                    self.redis.hset(
                        f"message:moderation:{message_id}",
                        "is_flagged",
                        True
                    )
                    self.redis.hset(
                        f"message:moderation:{message_id}",
                        "reason",
                        result_data.get('reason', '')
                    )
                else:
                    print(f"Message {message_id} passed moderation")
            
            elif service_type == 'sentiment':
                # Handle sentiment analysis result
                sentiment = result_data.get('sentiment')
                confidence = result_data.get('confidence', 0)
                print(f"Message {message_id} sentiment: {sentiment} (confidence: {confidence})")
                
                # Store sentiment result
                self.redis.hset(
                    f"message:sentiment:{message_id}",
                    "sentiment",
                    sentiment
                )
                self.redis.hset(
                    f"message:sentiment:{message_id}",
                    "confidence",
                    confidence
                )
            
            elif service_type == 'smart_reply':
                # Handle smart reply suggestions
                suggestions = result_data.get('suggestions', [])
                chat_id = result_data.get('chat_id')
                print(f"Generated {len(suggestions)} smart replies for chat {chat_id}")
                
                # Store smart reply suggestions
                self.redis.set(
                    f"chat:smart_replies:{chat_id}",
                    suggestions,
                    expire=300  # 5 minutes
                )
            
            elif service_type == 'translation':
                # Handle translation result
                translated_text = result_data.get('translated_text')
                target_language = result_data.get('target_language')
                print(f"Message {message_id} translated to {target_language}")
                
                # Store translation
                self.redis.hset(
                    f"message:translation:{message_id}",
                    target_language,
                    translated_text
                )
            
            elif service_type == 'summarization':
                # Handle chat summarization
                summary = result_data.get('summary')
                chat_id = result_data.get('chat_id')
                print(f"Generated summary for chat {chat_id}")
                
                # Store summary
                self.redis.set(
                    f"chat:summary:{chat_id}",
                    summary,
                    expire=3600  # 1 hour
                )
            
        except Exception as e:
            print(f"Error processing AI result for {service_type}: {e}")
    
    def process_media_result(self, media_type: str, result_data: Dict[str, Any]):
        """Process media service results"""
        try:
            message_id = result_data.get('message_id')
            
            if media_type == 'image':
                # Handle image processing result
                processed_url = result_data.get('processed_url')
                thumbnail_url = result_data.get('thumbnail_url')
                is_safe = result_data.get('is_safe', True)
                
                print(f"Image processed for message {message_id}")
                
                # Store processed image info
                self.redis.hset(
                    f"message:media:{message_id}",
                    "processed_url",
                    processed_url
                )
                self.redis.hset(
                    f"message:media:{message_id}",
                    "thumbnail_url",
                    thumbnail_url
                )
                self.redis.hset(
                    f"message:media:{message_id}",
                    "is_safe",
                    is_safe
                )
                
                if not is_safe:
                    print(f"Image in message {message_id} flagged as unsafe")
            
            elif media_type == 'audio':
                # Handle audio processing result
                processed_url = result_data.get('processed_url')
                duration = result_data.get('duration')
                transcription = result_data.get('transcription')
                
                print(f"Audio processed for message {message_id}")
                
                # Store processed audio info
                self.redis.hset(
                    f"message:media:{message_id}",
                    "processed_url",
                    processed_url
                )
                self.redis.hset(
                    f"message:media:{message_id}",
                    "duration",
                    duration
                )
                if transcription:
                    self.redis.hset(
                        f"message:media:{message_id}",
                        "transcription",
                        transcription
                    )
            
        except Exception as e:
            print(f"Error processing media result for {media_type}: {e}")


def main():
    """Main entry point for the message router service"""
    print("Starting Message Router Service...")
    
    router_service = MessageRouterService()
    
    try:
        router_service.start()
    except KeyboardInterrupt:
        print("\nShutting down Message Router Service...")
        router_service.stop()


if __name__ == "__main__":
    main()
