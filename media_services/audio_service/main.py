"""
Audio Processing Service for compression and transcription
"""
import json
import sys
import os
from typing import Dict, Any

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class AudioService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
    def start(self):
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Audio Service started")
        
        self.rabbitmq.consume_messages('media.audio_processing', self.handle_audio_request)
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Audio Service stopped")
    
    def handle_audio_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        try:
            message_id = message_data.get('message_id')
            audio_url = message_data.get('media_url')
            
            print(f"Processing audio for message {message_id}")
            
            # Process audio
            processed_result = self.process_audio(audio_url)
            
            result_data = {
                'message_id': message_id,
                'original_url': audio_url,
                'processed_url': processed_result['processed_url'],
                'duration': processed_result['duration'],
                'transcription': processed_result['transcription'],
                'file_size': processed_result['file_size']
            }
            
            self.rabbitmq.publish_message('media.processing', 'media.audio.result', result_data)
            
            return True
        except Exception as e:
            print(f"Error processing audio: {e}")
            return False
    
    def process_audio(self, audio_url: str) -> Dict[str, Any]:
        """Process audio: compress and transcribe"""
        try:
            # Placeholder implementation
            return {
                'processed_url': f"{audio_url}_processed",
                'duration': 30.5,  # seconds
                'transcription': "[Audio transcription placeholder]",
                'file_size': 128000  # bytes
            }
            
        except Exception as e:
            print(f"Error in audio processing: {e}")
            return {
                'processed_url': audio_url,
                'duration': 0,
                'transcription': "",
                'file_size': 0
            }


def main():
    service = AudioService()
    try:
        service.start()
    except KeyboardInterrupt:
        service.stop()


if __name__ == "__main__":
    main()
