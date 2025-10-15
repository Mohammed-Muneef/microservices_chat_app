"""
Translation Service for real-time message translation
"""
import json
import sys
import os
from typing import Dict, Any

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class TranslationService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
        # Supported languages (ISO 639-1 codes)
        self.supported_languages = {
            'en': 'English',
            'es': 'Spanish',
            'fr': 'French',
            'de': 'German',
            'it': 'Italian',
            'pt': 'Portuguese',
            'ru': 'Russian',
            'ja': 'Japanese',
            'ko': 'Korean',
            'zh': 'Chinese',
            'ar': 'Arabic',
            'hi': 'Hindi'
        }
        
    def start(self):
        """Start the translation service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Translation Service started")
        
        self.setup_message_handlers()
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Translation Service...")
            self.stop()
    
    def stop(self):
        """Stop the translation service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Translation Service stopped")
    
    def setup_message_handlers(self):
        """Set up message handlers for translation queue"""
        self.rabbitmq.consume_messages(
            'ai.translation',
            self.handle_translation_request
        )
    
    def handle_translation_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle translation request"""
        try:
            message_id = message_data.get('message_id')
            content = message_data.get('content', '')
            target_language = message_data.get('target_language', 'en')
            source_language = message_data.get('source_language', 'auto')
            
            print(f"Translating message {message_id} to {target_language}")
            
            # Perform translation
            translation_result = self.translate_text(content, target_language, source_language)
            
            # Prepare result message
            result_data = {
                'message_id': message_id,
                'original_text': content,
                'translated_text': translation_result['translated_text'],
                'source_language': translation_result['detected_language'],
                'target_language': target_language,
                'confidence': translation_result['confidence']
            }
            
            # Send result back
            self.rabbitmq.publish_message(
                'ai.processing',
                'ai.translation.result',
                result_data
            )
            
            print(f"Translation complete for message {message_id}")
            return True
            
        except Exception as e:
            print(f"Error in translation request: {e}")
            return False
    
    def translate_text(self, text: str, target_lang: str, source_lang: str = 'auto') -> Dict[str, Any]:
        """Translate text to target language"""
        try:
            # Placeholder implementation - in production use Google Translate API, Azure Translator, or OpenAI
            
            # Simple mock translation for demonstration
            if target_lang == 'es':
                translations = {
                    'hello': 'hola',
                    'goodbye': 'adiós',
                    'thank you': 'gracias',
                    'yes': 'sí',
                    'no': 'no'
                }
            elif target_lang == 'fr':
                translations = {
                    'hello': 'bonjour',
                    'goodbye': 'au revoir',
                    'thank you': 'merci',
                    'yes': 'oui',
                    'no': 'non'
                }
            else:
                translations = {}
            
            # Mock translation
            translated_text = text.lower()
            for english, translation in translations.items():
                translated_text = translated_text.replace(english, translation)
            
            return {
                'translated_text': translated_text,
                'detected_language': 'en',  # Mock detected language
                'confidence': 0.95
            }
            
        except Exception as e:
            print(f"Error in translation: {e}")
            return {
                'translated_text': text,  # Return original text if translation fails
                'detected_language': 'unknown',
                'confidence': 0.0
            }


def main():
    """Main entry point for the translation service"""
    print("Starting Translation Service...")
    
    translation_service = TranslationService()
    
    try:
        translation_service.start()
    except KeyboardInterrupt:
        print("\nShutting down Translation Service...")
        translation_service.stop()


if __name__ == "__main__":
    main()
