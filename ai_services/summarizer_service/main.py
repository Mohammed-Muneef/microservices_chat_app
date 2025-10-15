"""
Chat Summarization Service for generating TL;DR summaries
"""
import json
import sys
import os
from typing import Dict, Any, List

sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient


class SummarizerService:
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.running = False
        
    def start(self):
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Summarizer Service started")
        
        self.rabbitmq.consume_messages('ai.summarization', self.handle_summarization_request)
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Summarizer Service stopped")
    
    def handle_summarization_request(self, message_data: Dict[str, Any], method, properties) -> bool:
        try:
            chat_id = message_data.get('chat_id')
            messages = message_data.get('messages', [])
            
            print(f"Generating summary for chat {chat_id} with {len(messages)} messages")
            
            summary = self.generate_summary(messages)
            
            result_data = {
                'chat_id': chat_id,
                'summary': summary,
                'message_count': len(messages)
            }
            
            self.rabbitmq.publish_message('ai.processing', 'ai.summarization.result', result_data)
            
            return True
        except Exception as e:
            print(f"Error in summarization: {e}")
            return False
    
    def generate_summary(self, messages: List[Dict]) -> str:
        """Generate a simple summary (placeholder implementation)"""
        if not messages:
            return "No messages to summarize."
        
        total_messages = len(messages)
        participants = set(msg.get('sender_username') for msg in messages)
        
        # Extract key topics (simplified)
        all_text = " ".join(msg.get('content', '') for msg in messages)
        words = all_text.lower().split()
        
        # Simple keyword extraction
        common_words = ['the', 'a', 'an', 'and', 'or', 'but', 'in', 'on', 'at', 'to', 'for', 'of', 'with', 'by', 'is', 'are', 'was', 'were']
        keywords = [word for word in words if len(word) > 4 and word not in common_words]
        
        # Count frequency
        word_freq = {}
        for word in keywords:
            word_freq[word] = word_freq.get(word, 0) + 1
        
        # Get top 3 keywords
        top_keywords = sorted(word_freq.items(), key=lambda x: x[1], reverse=True)[:3]
        
        summary = f"Chat summary: {total_messages} messages from {len(participants)} participants"
        if top_keywords:
            topic_words = [word for word, freq in top_keywords]
            summary += f". Main topics discussed: {', '.join(topic_words)}"
        
        return summary


def main():
    service = SummarizerService()
    try:
        service.start()
    except KeyboardInterrupt:
        service.stop()


if __name__ == "__main__":
    main()
