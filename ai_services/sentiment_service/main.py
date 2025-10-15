"""
Sentiment Analysis Service for detecting message emotions and mood
"""
import asyncio
import json
import sys
import os
import re
from typing import Dict, Any, List
from textblob import TextBlob

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class SentimentAnalysisService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
        # Emotion keywords for enhanced sentiment analysis
        self.emotion_keywords = {
            'joy': ['happy', 'joy', 'excited', 'thrilled', 'delighted', 'cheerful', 'glad', 'pleased', '😊', '😄', '😃', '🎉', '❤️'],
            'sadness': ['sad', 'depressed', 'disappointed', 'upset', 'down', 'blue', 'miserable', '😢', '😭', '😞', '💔'],
            'anger': ['angry', 'mad', 'furious', 'irritated', 'annoyed', 'pissed', 'rage', '😡', '😠', '🤬'],
            'fear': ['scared', 'afraid', 'terrified', 'worried', 'anxious', 'nervous', 'frightened', '😨', '😰', '😱'],
            'surprise': ['surprised', 'shocked', 'amazed', 'astonished', 'stunned', '😲', '😮', '🤯'],
            'disgust': ['disgusted', 'gross', 'yuck', 'eww', 'sick', 'nasty', '🤢', '🤮', '😷'],
            'love': ['love', 'adore', 'cherish', 'affection', 'romantic', 'crush', '💕', '💖', '💝', '😍'],
            'excitement': ['amazing', 'awesome', 'fantastic', 'incredible', 'outstanding', 'brilliant', '🔥', '⭐', '✨']
        }
        
        # Intensity modifiers
        self.intensity_modifiers = {
            'very': 1.5,
            'extremely': 2.0,
            'really': 1.3,
            'so': 1.4,
            'quite': 1.2,
            'pretty': 1.1,
            'somewhat': 0.8,
            'slightly': 0.7,
            'a bit': 0.6
        }
        
    def start(self):
        """Start the sentiment analysis service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Sentiment Analysis Service started")
        
        # Set up message handlers
        self.setup_message_handlers()
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Sentiment Analysis Service...")
            self.stop()
    
    def stop(self):
        """Stop the sentiment analysis service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Sentiment Analysis Service stopped")
    
    def setup_message_handlers(self):
        """Set up message handlers for sentiment analysis queue"""
        self.rabbitmq.consume_messages(
            'ai.sentiment',
            self.handle_sentiment_request
        )
    
    def handle_sentiment_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle sentiment analysis request"""
        try:
            message_id = message_data.get('message_id')
            content = message_data.get('content', '')
            chat_id = message_data.get('chat_id')
            
            print(f"Analyzing sentiment for message {message_id}: {content[:50]}...")
            
            # Perform sentiment analysis
            sentiment_result = self.analyze_sentiment(content)
            
            # Prepare result message
            result_data = {
                'message_id': message_id,
                'chat_id': chat_id,
                'sentiment': sentiment_result['sentiment'],
                'confidence': sentiment_result['confidence'],
                'polarity': sentiment_result['polarity'],
                'subjectivity': sentiment_result['subjectivity'],
                'emotions': sentiment_result['emotions'],
                'intensity': sentiment_result['intensity']
            }
            
            # Send result back
            self.rabbitmq.publish_message(
                'ai.processing',
                'ai.sentiment.result',
                result_data
            )
            
            print(f"Sentiment analysis complete for message {message_id}: {sentiment_result['sentiment']} (confidence: {sentiment_result['confidence']:.2f})")
            
            return True
            
        except Exception as e:
            print(f"Error in sentiment analysis request: {e}")
            return False
    
    def analyze_sentiment(self, content: str) -> Dict[str, Any]:
        """Perform comprehensive sentiment analysis"""
        try:
            # Basic sentiment using TextBlob
            blob = TextBlob(content)
            polarity = blob.sentiment.polarity  # -1 (negative) to 1 (positive)
            subjectivity = blob.sentiment.subjectivity  # 0 (objective) to 1 (subjective)
            
            # Determine primary sentiment
            if polarity > 0.1:
                primary_sentiment = 'positive'
            elif polarity < -0.1:
                primary_sentiment = 'negative'
            else:
                primary_sentiment = 'neutral'
            
            # Calculate confidence based on polarity strength
            confidence = min(abs(polarity) + 0.3, 1.0)
            
            # Detect emotions
            emotions = self.detect_emotions(content.lower())
            
            # Detect intensity
            intensity = self.detect_intensity(content.lower())
            
            # Adjust sentiment based on emotions and intensity
            adjusted_sentiment = self.adjust_sentiment_with_emotions(
                primary_sentiment, emotions, intensity
            )
            
            return {
                'sentiment': adjusted_sentiment['sentiment'],
                'confidence': adjusted_sentiment['confidence'],
                'polarity': polarity,
                'subjectivity': subjectivity,
                'emotions': emotions,
                'intensity': intensity
            }
            
        except Exception as e:
            print(f"Error in sentiment analysis: {e}")
            return {
                'sentiment': 'neutral',
                'confidence': 0.5,
                'polarity': 0.0,
                'subjectivity': 0.0,
                'emotions': {},
                'intensity': 1.0
            }
    
    def detect_emotions(self, content: str) -> Dict[str, float]:
        """Detect specific emotions in the content"""
        emotions_found = {}
        
        for emotion, keywords in self.emotion_keywords.items():
            emotion_score = 0.0
            keyword_count = 0
            
            for keyword in keywords:
                # Count occurrences of each keyword
                if keyword in content:
                    if keyword.startswith('�') or keyword.startswith('🔥') or keyword.startswith('⭐') or keyword.startswith('✨') or keyword.startswith('❤️') or keyword.startswith('💔') or keyword.startswith('💕') or keyword.startswith('💖') or keyword.startswith('💝'):
                        # Emojis have higher weight
                        emotion_score += 0.8
                    else:
                        # Regular keywords
                        emotion_score += 0.5
                    keyword_count += 1
            
            if emotion_score > 0:
                # Normalize score
                emotions_found[emotion] = min(emotion_score / len(keywords) * 10, 1.0)
        
        return emotions_found
    
    def detect_intensity(self, content: str) -> float:
        """Detect intensity modifiers in the content"""
        intensity = 1.0
        
        for modifier, multiplier in self.intensity_modifiers.items():
            if modifier in content:
                intensity = max(intensity, multiplier)
        
        # Check for exclamation marks
        exclamation_count = content.count('!')
        if exclamation_count > 0:
            intensity *= (1 + exclamation_count * 0.2)
        
        # Check for all caps words
        words = content.split()
        caps_count = sum(1 for word in words if word.isupper() and len(word) > 2)
        if caps_count > 0:
            intensity *= (1 + caps_count * 0.3)
        
        # Cap the intensity
        return min(intensity, 3.0)
    
    def adjust_sentiment_with_emotions(self, primary_sentiment: str, emotions: Dict[str, float], intensity: float) -> Dict[str, Any]:
        """Adjust sentiment based on detected emotions and intensity"""
        confidence_boost = 0.0
        final_sentiment = primary_sentiment
        
        # If strong positive emotions are detected
        if any(emotion in ['joy', 'love', 'excitement'] for emotion in emotions):
            positive_score = sum(emotions.get(emotion, 0) for emotion in ['joy', 'love', 'excitement'])
            if positive_score > 0.5:
                final_sentiment = 'positive'
                confidence_boost += positive_score * 0.3
        
        # If strong negative emotions are detected
        if any(emotion in ['sadness', 'anger', 'fear', 'disgust'] for emotion in emotions):
            negative_score = sum(emotions.get(emotion, 0) for emotion in ['sadness', 'anger', 'fear', 'disgust'])
            if negative_score > 0.5:
                final_sentiment = 'negative'
                confidence_boost += negative_score * 0.3
        
        # Adjust for intensity
        final_confidence = min(0.5 + confidence_boost + (intensity - 1) * 0.1, 1.0)
        
        return {
            'sentiment': final_sentiment,
            'confidence': final_confidence
        }
    
    def analyze_with_openai(self, content: str) -> Dict[str, Any]:
        """Analyze sentiment using OpenAI API (if configured)"""
        try:
            if not settings.OPENAI_API_KEY:
                return None
            
            # This is a placeholder for OpenAI API integration
            # In production, you would implement the actual OpenAI API calls
            print("OpenAI sentiment analysis (placeholder)")
            
            # Simulated OpenAI response
            return {
                'sentiment': 'neutral',
                'confidence': 0.7,
                'emotions': ['neutral']
            }
            
        except Exception as e:
            print(f"Error with OpenAI sentiment analysis: {e}")
            return None


def main():
    """Main entry point for the sentiment analysis service"""
    print("Starting Sentiment Analysis Service...")
    
    sentiment_service = SentimentAnalysisService()
    
    try:
        sentiment_service.start()
    except KeyboardInterrupt:
        print("\nShutting down Sentiment Analysis Service...")
        sentiment_service.stop()


if __name__ == "__main__":
    main()
