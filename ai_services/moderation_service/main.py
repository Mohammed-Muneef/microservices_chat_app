"""
Content Moderation Service using Azure AI Content Safety
"""
import asyncio
import json
import sys
import os
from typing import Dict, Any, List
from datetime import datetime
import aiohttp
from dataclasses import dataclass

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))

from common.config import settings
from common.rabbitmq import RabbitMQClient

@dataclass
class ModerationResult:
    """Result of content moderation"""
    is_safe: bool
    severity: str  # "Safe", "Low", "Medium", "High"
    categories: List[str]
    confidence_scores: Dict[str, float]
    reason: str = ""

class AzureContentSafetyClient:
    """Azure AI Content Safety client"""
    def __init__(self):
        self.endpoint = settings.AZURE_CONTENT_MODERATOR_ENDPOINT
        self.api_key = settings.AZURE_CONTENT_MODERATOR_KEY
        self.api_version = "2023-10-01"
        
        if not self.endpoint or not self.api_key:
            raise ValueError("Azure Content Safety endpoint and key must be configured")
    
    async def analyze_text(self, text: str) -> ModerationResult:
        """Analyze text content for safety"""
        url = f"{self.endpoint}/contentsafety/text:analyze?api-version={self.api_version}"
        
        headers = {
            "Ocp-Apim-Subscription-Key": self.api_key,
            "Content-Type": "application/json"
        }
        
        payload = {
            "text": text,
            "categories": ["Hate", "SelfHarm", "Sexual", "Violence"],
            "blocklistNames": [],
            "haltOnBlocklistHit": False,
            "outputType": "FourSeverityLevels"
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload) as response:
                    if response.status == 200:
                        result = await response.json()
                        return self._parse_text_result(result)
                    else:
                        error_text = await response.text()
                        print(f"Azure Content Safety API error: {response.status} - {error_text}")
                        return ModerationResult(
                            is_safe=True,  # Default to safe on API error
                            severity="Safe",
                            categories=[],
                            confidence_scores={},
                            reason="API error - defaulting to safe"
                        )
        except Exception as e:
            print(f"Error calling Azure Content Safety API: {e}")
            return ModerationResult(
                is_safe=True,
                severity="Safe",
                categories=[],
                confidence_scores={},
                reason=f"Exception occurred: {str(e)}"
            )
    
    async def analyze_image(self, image_url: str) -> ModerationResult:
        """Analyze image content for safety"""
        url = f"{self.endpoint}/contentsafety/image:analyze?api-version={self.api_version}"
        
        headers = {
            "Ocp-Apim-Subscription-Key": self.api_key,
            "Content-Type": "application/json"
        }
        
        payload = {
            "image": {
                "url": image_url
            },
            "categories": ["Hate", "SelfHarm", "Sexual", "Violence"],
            "outputType": "FourSeverityLevels"
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(url, headers=headers, json=payload) as response:
                    if response.status == 200:
                        result = await response.json()
                        return self._parse_image_result(result)
                    else:
                        error_text = await response.text()
                        print(f"Azure Content Safety API error: {response.status} - {error_text}")
                        return ModerationResult(
                            is_safe=True,
                            severity="Safe",
                            categories=[],
                            confidence_scores={},
                            reason="API error - defaulting to safe"
                        )
        except Exception as e:
            print(f"Error calling Azure Content Safety API: {e}")
            return ModerationResult(
                is_safe=True,
                severity="Safe",
                categories=[],
                confidence_scores={},
                reason=f"Exception occurred: {str(e)}"
            )
    
    def _parse_text_result(self, result: Dict) -> ModerationResult:
        """Parse Azure Content Safety text analysis result"""
        categories_analysis = result.get("categoriesAnalysis", [])
        
        flagged_categories = []
        confidence_scores = {}
        max_severity = 0
        severity_map = {0: "Safe", 2: "Low", 4: "Medium", 6: "High"}
        
        for category in categories_analysis:
            category_name = category.get("category")
            severity = category.get("severity", 0)
            
            confidence_scores[category_name] = severity / 6.0  # Normalize to 0-1
            
            if severity > 0:
                flagged_categories.append(category_name)
                max_severity = max(max_severity, severity)
        
        is_safe = max_severity <= 2  # Allow only Safe and Low severity
        severity_level = severity_map.get(max_severity, "Safe")
        
        return ModerationResult(
            is_safe=is_safe,
            severity=severity_level,
            categories=flagged_categories,
            confidence_scores=confidence_scores,
            reason=f"Flagged categories: {', '.join(flagged_categories)}" if flagged_categories else "Content is safe"
        )
    
    def _parse_image_result(self, result: Dict) -> ModerationResult:
        """Parse Azure Content Safety image analysis result"""
        categories_analysis = result.get("categoriesAnalysis", [])
        
        flagged_categories = []
        confidence_scores = {}
        max_severity = 0
        severity_map = {0: "Safe", 2: "Low", 4: "Medium", 6: "High"}
        
        for category in categories_analysis:
            category_name = category.get("category")
            severity = category.get("severity", 0)
            
            confidence_scores[category_name] = severity / 6.0
            
            if severity > 0:
                flagged_categories.append(category_name)
                max_severity = max(max_severity, severity)
        
        is_safe = max_severity <= 2
        severity_level = severity_map.get(max_severity, "Safe")
        
        return ModerationResult(
            is_safe=is_safe,
            severity=severity_level,
            categories=flagged_categories,
            confidence_scores=confidence_scores,
            reason=f"Flagged categories: {', '.join(flagged_categories)}" if flagged_categories else "Content is safe"
        )

class ModerationService:
    """Content moderation service"""
    
    def __init__(self):
        self.rabbitmq = RabbitMQClient()
        self.azure_client = AzureContentSafetyClient()
        self.running = False
    
    async def start(self):
        """Start the moderation service"""
        if not self.rabbitmq.connect():
            print("Failed to connect to RabbitMQ")
            return
        
        self.running = True
        print("Moderation Service started")
        
        # Set up message handlers
        self.rabbitmq.consume_messages(
            'moderation.text',
            self.handle_text_moderation
        )
        
        self.rabbitmq.consume_messages(
            'moderation.image',
            self.handle_image_moderation
        )
        
        try:
            self.rabbitmq.start_consuming()
        except KeyboardInterrupt:
            print("Stopping Moderation Service...")
            await self.stop()
    
    async def stop(self):
        """Stop the moderation service"""
        self.running = False
        self.rabbitmq.stop_consuming()
        self.rabbitmq.disconnect()
        print("Moderation Service stopped")
    
    async def handle_text_moderation(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle text moderation requests"""
        try:
            text_content = message_data.get('content', '')
            message_id = message_data.get('message_id')
            chat_id = message_data.get('chat_id')
            
            print(f"Moderating text for message {message_id}")
            
            # Analyze text with Azure Content Safety
            result = await self.azure_client.analyze_text(text_content)
            
            # Prepare response
            response = {
                'message_id': message_id,
                'chat_id': chat_id,
                'moderation_result': {
                    'is_safe': result.is_safe,
                    'severity': result.severity,
                    'categories': result.categories,
                    'confidence_scores': result.confidence_scores,
                    'reason': result.reason
                },
                'timestamp': datetime.utcnow().isoformat(),
                'service': 'azure_content_safety'
            }
            
            # Send result back
            self.rabbitmq.publish_message(
                'moderation.results',
                response
            )
            
            print(f"Text moderation completed for message {message_id}: {'SAFE' if result.is_safe else 'FLAGGED'}")
            return True
            
        except Exception as e:
            print(f"Error in text moderation: {e}")
            return False
    
    async def handle_image_moderation(self, message_data: Dict[str, Any], method, properties) -> bool:
        """Handle image moderation requests"""
        try:
            image_url = message_data.get('image_url', '')
            message_id = message_data.get('message_id')
            chat_id = message_data.get('chat_id')
            
            print(f"Moderating image for message {message_id}")
            
            # Analyze image with Azure Content Safety
            result = await self.azure_client.analyze_image(image_url)
            
            # Prepare response
            response = {
                'message_id': message_id,
                'chat_id': chat_id,
                'moderation_result': {
                    'is_safe': result.is_safe,
                    'severity': result.severity,
                    'categories': result.categories,
                    'confidence_scores': result.confidence_scores,
                    'reason': result.reason
                },
                'timestamp': datetime.utcnow().isoformat(),
                'service': 'azure_content_safety'
            }
            
            # Send result back
            self.rabbitmq.publish_message(
                'moderation.results',
                response
            )
            
            print(f"Image moderation completed for message {message_id}: {'SAFE' if result.is_safe else 'FLAGGED'}")
            return True
            
        except Exception as e:
            print(f"Error in image moderation: {e}")
            return False

async def main():
    """Main entry point"""
    print("Starting Azure Content Safety Moderation Service...")
    service = ModerationService()
    await service.start()

if __name__ == "__main__":
    asyncio.run(main())