"""
RabbitMQ client and message queue utilities for the real-time chat application.
"""
import pika
import json
import asyncio
import threading
from typing import Any, Callable, Optional, Dict
from datetime import datetime
from common.config import settings


class RabbitMQClient:
    def __init__(self):
        self.connection = None
        self.channel = None
        self.is_connected = False
        
    def connect(self):
        """Establish connection to RabbitMQ"""
        try:
            self.connection = pika.BlockingConnection(
                pika.URLParameters(settings.RABBITMQ_URL)
            )
            self.channel = self.connection.channel()
            self.is_connected = True
            print("Connected to RabbitMQ")
            return True
        except Exception as e:
            print(f"Failed to connect to RabbitMQ: {e}")
            self.is_connected = False
            return False
    
    def disconnect(self):
        """Close connection to RabbitMQ"""
        if self.connection and not self.connection.is_closed:
            self.connection.close()
        self.is_connected = False
        print("Disconnected from RabbitMQ")
    
    def declare_exchange(self, exchange_name: str, exchange_type: str = 'topic'):
        """Declare an exchange"""
        if not self.is_connected:
            self.connect()
        
        self.channel.exchange_declare(
            exchange=exchange_name,
            exchange_type=exchange_type,
            durable=True
        )
    
    def declare_queue(self, queue_name: str, durable: bool = True):
        """Declare a queue"""
        if not self.is_connected:
            self.connect()
        
        self.channel.queue_declare(queue=queue_name, durable=durable)
    
    def bind_queue(self, queue_name: str, exchange_name: str, routing_key: str):
        """Bind a queue to an exchange with a routing key"""
        if not self.is_connected:
            self.connect()
        
        self.channel.queue_bind(
            exchange=exchange_name,
            queue=queue_name,
            routing_key=routing_key
        )
    
    def publish_message(self, exchange: str, routing_key: str, message: Any, 
                       properties: Optional[pika.BasicProperties] = None):
        """Publish a message to an exchange"""
        if not self.is_connected:
            self.connect()
        
        if isinstance(message, (dict, list)):
            message = json.dumps(message)
        
        if properties is None:
            properties = pika.BasicProperties(
                delivery_mode=2,  # Make message persistent
                timestamp=int(datetime.now().timestamp()),
                content_type='application/json'
            )
        
        try:
            self.channel.basic_publish(
                exchange=exchange,
                routing_key=routing_key,
                body=message,
                properties=properties
            )
            return True
        except Exception as e:
            print(f"Failed to publish message: {e}")
            return False
    
    def consume_messages(self, queue_name: str, callback: Callable, auto_ack: bool = False):
        """Consume messages from a queue"""
        if not self.is_connected:
            self.connect()

        self.declare_queue(queue_name, durable=True)
        
        def wrapper(ch, method, properties, body):
            try:
                # Try to parse JSON
                try:
                    message = json.loads(body.decode('utf-8'))
                except json.JSONDecodeError:
                    message = body.decode('utf-8')
                
                # Call the callback function
                result = callback(message, method, properties)
                
                # Acknowledge message if not auto_ack and callback successful
                if not auto_ack and result:
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                elif not auto_ack and not result:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)
                    
            except Exception as e:
                print(f"Error processing message: {e}")
                if not auto_ack:
                    ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
        
        self.channel.basic_consume(
            queue=queue_name,
            on_message_callback=wrapper,
            auto_ack=auto_ack
        )
    
    def start_consuming(self):
        """Start consuming messages"""
        print("Starting to consume messages...")
        self.channel.start_consuming()
    
    def stop_consuming(self):
        """Stop consuming messages"""
        self.channel.stop_consuming()


class MessageRouter:
    """Message routing utility for the chat application"""
    
    def __init__(self, rabbitmq_client: RabbitMQClient):
        self.rabbitmq = rabbitmq_client
        self.setup_exchanges_and_queues()
    
    def setup_exchanges_and_queues(self):
        """Set up exchanges and queues for the chat application"""
        # Main exchange for chat messages
        self.rabbitmq.declare_exchange('chat.messages', 'topic')
        
        # Exchange for AI processing
        self.rabbitmq.declare_exchange('ai.processing', 'topic')
        
        # Exchange for media processing
        self.rabbitmq.declare_exchange('media.processing', 'topic')
        
        # Exchange for notifications
        self.rabbitmq.declare_exchange('notifications', 'topic')
        
        # Queues for different services
        queues = [
            'chat.new_message',
            'chat.edit_message',
            'chat.delete_message',
            'ai.moderation',
            'ai.sentiment',
            'ai.smart_reply',
            'ai.translation',
            'ai.summarization',
            'ai.whisper',
            'media.image_processing',
            'media.audio_processing',
            'delivery.redis',
            'delivery.database',
            'notifications.push'
        ]
        
        for queue in queues:
            self.rabbitmq.declare_queue(queue)
        
        # Bind queues to exchanges
        bindings = [
            ('chat.new_message', 'chat.messages', 'message.new'),
            ('chat.edit_message', 'chat.messages', 'message.edit'),
            ('chat.delete_message', 'chat.messages', 'message.delete'),
            ('ai.moderation', 'ai.processing', 'ai.moderate'),
            ('ai.sentiment', 'ai.processing', 'ai.sentiment'),
            ('ai.smart_reply', 'ai.processing', 'ai.smart_reply'),
            ('ai.translation', 'ai.processing', 'ai.translate'),
            ('ai.summarization', 'ai.processing', 'ai.summarize'),
            ('ai.whisper', 'ai.processing', 'ai.whisper'),
            ('media.image_processing', 'media.processing', 'media.image'),
            ('media.audio_processing', 'media.processing', 'media.audio'),
            ('delivery.redis', 'chat.messages', 'delivery.redis'),
            ('delivery.database', 'chat.messages', 'delivery.database'),
            ('notifications.push', 'notifications', 'notify.*')
        ]
        
        for queue, exchange, routing_key in bindings:
            self.rabbitmq.bind_queue(queue, exchange, routing_key)
    
    def route_new_message(self, message_data: Dict):
        """Route a new message to appropriate services"""
        # Send to delivery service
        self.rabbitmq.publish_message(
            'chat.messages', 
            'delivery.redis', 
            message_data
        )
        self.rabbitmq.publish_message(
            'chat.messages', 
            'delivery.database', 
            message_data
        )
        
        # Send for AI processing if text message
        if message_data.get('message_type') == 'text':
            self.rabbitmq.publish_message(
                'ai.processing', 
                'ai.moderate', 
                message_data
            )
            self.rabbitmq.publish_message(
                'ai.processing', 
                'ai.sentiment', 
                message_data
            )
        
        # Send for media processing if needed
        if message_data.get('message_type') in ['image', 'audio']:
            self.rabbitmq.publish_message(
                'media.processing', 
                f"media.{message_data['message_type']}", 
                message_data
            )
    
    def route_ai_request(self, service_type: str, data: Dict):
        """Route AI processing requests"""
        routing_key = f"ai.{service_type}"
        self.rabbitmq.publish_message('ai.processing', routing_key, data)
    
    def route_media_request(self, media_type: str, data: Dict):
        """Route media processing requests"""
        routing_key = f"media.{media_type}"
        self.rabbitmq.publish_message('media.processing', routing_key, data)
    
    def send_notification(self, notification_type: str, data: Dict):
        """Send notification"""
        routing_key = f"notify.{notification_type}"
        self.rabbitmq.publish_message('notifications', routing_key, data)


class AsyncRabbitMQClient:
    """Async RabbitMQ client using aio-pika"""
    
    def __init__(self):
        self.connection = None
        self.channel = None
        self.is_connected = False
    
    async def connect(self):
        """Establish async connection to RabbitMQ"""
        try:
            import aio_pika
            self.connection = await aio_pika.connect_robust(settings.RABBITMQ_URL)
            self.channel = await self.connection.channel()
            self.is_connected = True
            print("Connected to RabbitMQ (async)")
            return True
        except ImportError:
            print("aio-pika not installed. Install with: pip install aio-pika")
            return False
        except Exception as e:
            print(f"Failed to connect to RabbitMQ (async): {e}")
            self.is_connected = False
            return False
    
    async def disconnect(self):
        """Close async connection to RabbitMQ"""
        if self.connection:
            await self.connection.close()
        self.is_connected = False
        print("Disconnected from RabbitMQ (async)")
    
    async def publish_message(self, exchange: str, routing_key: str, message: Any):
        """Publish a message asynchronously"""
        if not self.is_connected:
            await self.connect()
        
        import aio_pika
        
        if isinstance(message, (dict, list)):
            message = json.dumps(message)
        
        try:
            exchange_obj = await self.channel.declare_exchange(
                exchange, aio_pika.ExchangeType.TOPIC, durable=True
            )
            
            await exchange_obj.publish(
                aio_pika.Message(message.encode(), delivery_mode=2),
                routing_key=routing_key
            )
            return True
        except Exception as e:
            print(f"Failed to publish message (async): {e}")
            return False


# Global RabbitMQ instances
rabbitmq_client = RabbitMQClient()
message_router = MessageRouter(rabbitmq_client)
async_rabbitmq_client = AsyncRabbitMQClient()
