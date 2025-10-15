"""
Whisper Service for voice-to-text transcription
"""
import json
import sys
import os
from typing import Dict, Any

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class WhisperService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
    def start(self):
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Whisper Service started")
        
        self.rabbitmq.consume_messages('ai.whisper', self.handle_transcription_request)
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Whisper Service stopped")
    
    def handle_transcription_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        try:
            message_id = message_data.get('message_id')
            audio_url = message_data.get('audio_url')
            
            print(f"Transcribing audio for message {message_id}")
            
            # Placeholder transcription (in production, use OpenAI Whisper API)
            transcription = self.transcribe_audio(audio_url)
            
            result_data = {
                'message_id': message_id,
                'audio_url': audio_url,
                'transcription': transcription,
                'language': 'en',  # Detected language
                'confidence': 0.95
            }
            
            self.rabbitmq.publish_message('ai.processing', 'ai.whisper.result', result_data)
            
            return True
        except Exception as e:
            print(f"Error in transcription: {e}")
            return False
    
    def transcribe_audio(self, audio_url: str) -> str:
        """Transcribe audio file (placeholder implementation)"""
        # In production, implement actual Whisper API call
        return "[Audio transcription placeholder]"


def main():
    service = WhisperService()
    try:
        service.start()
    except KeyboardInterrupt:
        service.stop()


if __name__ == "__main__":
    main()
