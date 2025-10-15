"""
Image Processing Service for compression and content moderation
"""
import json
import sys
import os
from typing import Dict, Any
from PIL import Image
import requests
import io

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class ImageService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
        # Image processing settings
        self.max_width = 1920
        self.max_height = 1080
        self.quality = 85
        self.thumbnail_size = (200, 200)
        
    def start(self):
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Image Service started")
        
        self.rabbitmq.consume_messages('media.image_processing', self.handle_image_request)
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Image Service stopped")
    
    def handle_image_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        try:
            message_id = message_data.get('message_id')
            image_url = message_data.get('media_url')
            
            print(f"Processing image for message {message_id}")
            
            # Download and process image
            processed_result = self.process_image(image_url)
            
            result_data = {
                'message_id': message_id,
                'original_url': image_url,
                'processed_url': processed_result['processed_url'],
                'thumbnail_url': processed_result['thumbnail_url'],
                'is_safe': processed_result['is_safe'],
                'dimensions': processed_result['dimensions'],
                'file_size': processed_result['file_size']
            }
            
            self.rabbitmq.publish_message('media.processing', 'media.image.result', result_data)
            
            return True
        except Exception as e:
            print(f"Error processing image: {e}")
            return False
    
    def process_image(self, image_url: str) -> Dict[str, Any]:
        """Process image: resize, compress, and moderate"""
        try:
            # Download image (placeholder - in production, download from MinIO)
            # response = requests.get(image_url)
            # image = Image.open(io.BytesIO(response.content))
            
            # For demo purposes, return mock processed data
            return {
                'processed_url': f"{image_url}_processed",
                'thumbnail_url': f"{image_url}_thumb",
                'is_safe': True,
                'dimensions': {'width': 800, 'height': 600},
                'file_size': 245760  # bytes
            }
            
        except Exception as e:
            print(f"Error in image processing: {e}")
            return {
                'processed_url': image_url,
                'thumbnail_url': image_url,
                'is_safe': True,
                'dimensions': {'width': 0, 'height': 0},
                'file_size': 0
            }
    
    def moderate_image(self, image_path: str) -> bool:
        """Check if image is safe (placeholder implementation)"""
        # In production, use Azure Computer Vision or similar
        return True


def main():
    service = ImageService()
    try:
        service.start()
    except KeyboardInterrupt:
        service.stop()


if __name__ == "__main__":
    main()
