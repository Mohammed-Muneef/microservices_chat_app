"""
Smart Reply Service for generating AI-powered quick reply suggestions
"""
import asyncio
import json
import sys
import os
import re
from typing import Dict, Any, List

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class SmartReplyService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
        # Pre-defined smart reply templates based on common patterns
        self.reply_templates = {
            'greeting': {
                'patterns': [r'\b(hi|hello|hey|good morning|good afternoon|good evening)\b'],
                'replies': [
                    "Hi there! 👋",
                    "Hello!",
                    "Hey! How are you?",
                    "Good to hear from you!"
                ]
            },
            'question': {
                'patterns': [r'\?', r'\b(what|how|when|where|why|who)\b'],
                'replies': [
                    "That's a great question!",
                    "Let me think about that...",
                    "I'm not sure, but maybe...",
                    "Good point!"
                ]
            },
            'thanks': {
                'patterns': [r'\b(thank|thanks|thx|appreciate)\b'],
                'replies': [
                    "You're welcome! 😊",
                    "No problem!",
                    "Happy to help!",
                    "Anytime!"
                ]
            },
            'agreement': {
                'patterns': [r'\b(yes|yeah|yep|sure|definitely|absolutely|agree)\b'],
                'replies': [
                    "Great!",
                    "Awesome!",
                    "Perfect!",
                    "Sounds good!"
                ]
            },
            'disagreement': {
                'patterns': [r'\b(no|nope|disagree|wrong|incorrect)\b'],
                'replies': [
                    "I understand your point.",
                    "Fair enough.",
                    "I see where you're coming from.",
                    "That's valid too."
                ]
            },
            'positive': {
                'patterns': [r'\b(good|great|excellent|awesome|amazing|fantastic|wonderful)\b'],
                'replies': [
                    "That's fantastic! 🎉",
                    "So happy to hear that!",
                    "Awesome news!",
                    "That's great!"
                ]
            },
            'negative': {
                'patterns': [r'\b(bad|terrible|awful|horrible|sad|upset|disappointed)\b'],
                'replies': [
                    "I'm sorry to hear that.",
                    "That sounds tough.",
                    "Hope things get better!",
                    "Is there anything I can do to help?"
                ]
            },
            'goodbye': {
                'patterns': [r'\b(bye|goodbye|see you|take care|talk soon)\b'],
                'replies': [
                    "Goodbye! 👋",
                    "See you later!",
                    "Take care!",
                    "Talk to you soon!"
                ]
            },
            'help': {
                'patterns': [r'\b(help|assist|support|stuck|problem|issue)\b'],
                'replies': [
                    "I'm here to help!",
                    "What can I assist you with?",
                    "Let me help you with that.",
                    "How can I support you?"
                ]
            },
            'invitation': {
                'patterns': [r'\b(want to|would you like|invitation|invite|join)\b'],
                'replies': [
                    "Sounds interesting!",
                    "I'd love to!",
                    "Count me in!",
                    "Thanks for the invitation!"
                ]
            }
        }
        
        # Context-aware reply suggestions
        self.contextual_replies = {
            'meeting': [
                "When works best for you?",
                "I'll send a calendar invite.",
                "What's the agenda?",
                "Where should we meet?"
            ],
            'food': [
                "That sounds delicious!",
                "I'm getting hungry now!",
                "What's your favorite dish?",
                "We should try that together!"
            ],
            'work': [
                "How's the project going?",
                "Need any help with that?",
                "That sounds challenging.",
                "Great progress!"
            ],
            'weather': [
                "Perfect weather for...",
                "Hope it clears up!",
                "That's unusual weather!",
                "Good day to stay inside!"
            ]
        }
        
    def start(self):
        """Start the smart reply service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Smart Reply Service started")
        
        # Set up message handlers
        self.setup_message_handlers()
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Smart Reply Service...")
            self.stop()
    
    def stop(self):
        """Stop the smart reply service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Smart Reply Service stopped")
    
    def setup_message_handlers(self):
        """Set up message handlers for smart reply queue"""
        self.rabbitmq.consume_messages(
            'ai.smart_reply',
            self.handle_smart_reply_request
        )
    
    def handle_smart_reply_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle smart reply generation request"""
        try:
            message_id = message_data.get('message_id')
            content = message_data.get('content', '')
            chat_id = message_data.get('chat_id')
            sender_id = message_data.get('sender_id')
            
            print(f"Generating smart replies for message {message_id}: {content[:50]}...")
            
            # Generate smart reply suggestions
            suggestions = self.generate_smart_replies(content, chat_id)
            
            # Prepare result message
            result_data = {
                'message_id': message_id,
                'chat_id': chat_id,
                'sender_id': sender_id,
                'suggestions': suggestions,
                'context': self.analyze_context(content)
            }
            
            # Send result back
            self.rabbitmq.publish_message(
                'ai.processing',
                'ai.smart_reply.result',
                result_data
            )
            
            print(f"Generated {len(suggestions)} smart reply suggestions for message {message_id}")
            
            return True
            
        except Exception as e:
            print(f"Error in smart reply request: {e}")
            return False
    
    def generate_smart_replies(self, content: str, chat_id: int) -> List[str]:
        """Generate smart reply suggestions based on message content"""
        content_lower = content.lower()
        suggestions = []
        
        # Check for pattern-based replies
        pattern_suggestions = self.get_pattern_based_replies(content_lower)
        suggestions.extend(pattern_suggestions)
        
        # Check for contextual replies
        context_suggestions = self.get_contextual_replies(content_lower)
        suggestions.extend(context_suggestions)
        
        # Add emoji reactions if appropriate
        emoji_suggestions = self.get_emoji_reactions(content_lower)
        suggestions.extend(emoji_suggestions)
        
        # Use OpenAI for more sophisticated replies if available
        if settings.OPENAI_API_KEY:
            ai_suggestions = self.generate_ai_replies(content)
            if ai_suggestions:
                suggestions.extend(ai_suggestions)
        
        # Remove duplicates and limit to top 5 suggestions
        unique_suggestions = list(dict.fromkeys(suggestions))
        return unique_suggestions[:5]
    
    def get_pattern_based_replies(self, content: str) -> List[str]:
        """Get replies based on predefined patterns"""
        suggestions = []
        
        for category, template in self.reply_templates.items():
            for pattern in template['patterns']:
                if re.search(pattern, content, re.IGNORECASE):
                    # Add up to 2 replies from this category
                    suggestions.extend(template['replies'][:2])
                    break
        
        return suggestions
    
    def get_contextual_replies(self, content: str) -> List[str]:
        """Get replies based on detected context"""
        suggestions = []
        
        # Detect context keywords
        context_keywords = {
            'meeting': ['meeting', 'conference', 'call', 'appointment', 'schedule'],
            'food': ['food', 'eat', 'lunch', 'dinner', 'restaurant', 'hungry', 'recipe'],
            'work': ['work', 'project', 'deadline', 'boss', 'office', 'job', 'task'],
            'weather': ['weather', 'rain', 'sunny', 'cold', 'hot', 'snow', 'temperature']
        }
        
        for context, keywords in context_keywords.items():
            if any(keyword in content for keyword in keywords):
                if context in self.contextual_replies:
                    suggestions.extend(self.contextual_replies[context][:2])
        
        return suggestions
    
    def get_emoji_reactions(self, content: str) -> List[str]:
        """Get emoji reaction suggestions"""
        emoji_suggestions = []
        
        # Positive content
        if any(word in content for word in ['good', 'great', 'awesome', 'amazing', 'happy', 'love']):
            emoji_suggestions.extend(['👍', '❤️', '😊', '🎉'])
        
        # Negative content
        elif any(word in content for word in ['bad', 'sad', 'terrible', 'awful', 'disappointed']):
            emoji_suggestions.extend(['😢', '💔', '😞'])
        
        # Funny content
        elif any(word in content for word in ['funny', 'hilarious', 'lol', 'haha', 'joke']):
            emoji_suggestions.extend(['😂', '🤣', '😄'])
        
        # Questions
        elif '?' in content:
            emoji_suggestions.extend(['🤔', '❓'])
        
        return emoji_suggestions[:3]
    
    def analyze_context(self, content: str) -> Dict[str, Any]:
        """Analyze the context of the message"""
        context = {
            'type': 'general',
            'sentiment': 'neutral',
            'urgency': 'normal',
            'topics': []
        }
        
        content_lower = content.lower()
        
        # Determine message type
        if '?' in content:
            context['type'] = 'question'
        elif any(word in content_lower for word in ['help', 'urgent', 'asap', 'emergency']):
            context['type'] = 'request'
            context['urgency'] = 'high'
        elif any(word in content_lower for word in ['thank', 'thanks', 'appreciate']):
            context['type'] = 'gratitude'
        
        # Determine sentiment
        positive_words = ['good', 'great', 'happy', 'love', 'awesome', 'amazing']
        negative_words = ['bad', 'sad', 'terrible', 'hate', 'awful', 'horrible']
        
        positive_count = sum(1 for word in positive_words if word in content_lower)
        negative_count = sum(1 for word in negative_words if word in content_lower)
        
        if positive_count > negative_count:
            context['sentiment'] = 'positive'
        elif negative_count > positive_count:
            context['sentiment'] = 'negative'
        
        # Extract topics
        topic_keywords = {
            'work': ['work', 'job', 'project', 'meeting', 'deadline', 'boss'],
            'personal': ['family', 'friend', 'relationship', 'personal'],
            'entertainment': ['movie', 'music', 'game', 'fun', 'party'],
            'technology': ['computer', 'phone', 'app', 'software', 'tech'],
            'food': ['food', 'eat', 'restaurant', 'cook', 'recipe']
        }
        
        for topic, keywords in topic_keywords.items():
            if any(keyword in content_lower for keyword in keywords):
                context['topics'].append(topic)
        
        return context
    
    def generate_ai_replies(self, content: str) -> List[str]:
        """Generate AI-powered replies using OpenAI (placeholder)"""
        try:
            # This is a placeholder for OpenAI API integration
            # In production, you would implement actual OpenAI API calls
            print("Generating AI replies with OpenAI (placeholder)")
            
            # Simulated AI-generated replies
            ai_replies = [
                "That's interesting! Tell me more.",
                "I can relate to that.",
                "Thanks for sharing!"
            ]
            
            return ai_replies[:2]
            
        except Exception as e:
            print(f"Error generating AI replies: {e}")
            return []
    
    def get_conversation_history(self, chat_id: int) -> List[str]:
        """Get recent conversation history for better context (placeholder)"""
        # In production, this would fetch recent messages from the database or cache
        # to provide better context for smart reply generation
        return []


def main():
    """Main entry point for the smart reply service"""
    print("Starting Smart Reply Service...")
    
    smart_reply_service = SmartReplyService()
    
    try:
        smart_reply_service.start()
    except KeyboardInterrupt:
        print("\nShutting down Smart Reply Service...")
        smart_reply_service.stop()


if __name__ == "__main__":
    main()
