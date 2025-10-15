# Real-Time Chat Application

A comprehensive microservices-based real-time chat application with AI-powered features including content moderation, sentiment analysis, smart replies, translation, and media processing.

## 🏗️ Architecture

```
real_time_chat/
├── chat_service/           # WebSocket + REST API (FastAPI)
├── message_router/         # Message routing via RabbitMQ
├── ai_services/
│   ├── moderation_service/  # Content moderation & profanity filter
│   ├── sentiment_service/   # Emotion & mood detection
│   ├── smart_reply_service/ # AI-powered quick replies
│   ├── translator_service/  # Multi-language translation
│   ├── summarizer_service/  # Chat summarization (TL;DR)
│   └── whisper_service/     # Voice-to-text transcription
├── media_services/
│   ├── image_service/       # Image compression & moderation
│   └── audio_service/       # Audio compression & processing
├── delivery_service/        # Redis caching + PostgreSQL persistence
├── common/                  # Shared configurations & utilities
└── docker-compose.yml       # Infrastructure setup
```

## 🚀 Features

### Core Chat Features
- **Real-time messaging** with WebSocket connections
- **User authentication** with JWT tokens
- **Group chats** and direct messages
- **Message history** with pagination
- **Typing indicators** and online status
- **Message editing** and deletion

### AI-Powered Features
- **Content Moderation**: Automatic profanity and harmful content detection
- **Sentiment Analysis**: Real-time emotion detection in messages
- **Smart Replies**: AI-generated quick response suggestions
- **Translation**: Multi-language message translation
- **Chat Summarization**: TL;DR summaries of long conversations
- **Voice Transcription**: Speech-to-text using OpenAI Whisper

### Media Features
- **Image Processing**: Automatic compression and thumbnail generation
- **Audio Processing**: Compression and transcription
- **Content Safety**: Automated media moderation
- **File Storage**: MinIO object storage integration

### Infrastructure
- **Microservices Architecture**: Scalable and maintainable design
- **Message Queue**: RabbitMQ for reliable inter-service communication
- **Caching**: Redis for high-performance data access
- **Database**: PostgreSQL for persistent data storage
- **Containerization**: Docker for easy deployment

## 🛠️ Setup & Installation

### Prerequisites
- Docker and Docker Compose
- Python 3.11+ (for local development)
- Git

### Quick Start

1. **Clone the repository**
```bash
git clone <repository-url>
cd real_time_chat
```

2. **Environment Configuration**
```bash
cp .env.example .env
# Edit .env with your API keys and configuration
```

3. **Start the infrastructure**
```bash
docker-compose up -d postgres redis rabbitmq minio
```

4. **Build and start all services**
```bash
docker-compose up --build
```

5. **Access the application**
- Chat API: http://localhost:8000
- RabbitMQ Management: http://localhost:15672 (guest/guest)
- MinIO Console: http://localhost:9001 (minioadmin/minioadmin)

### Development Setup

For local development without Docker:

1. **Install dependencies for each service**
```bash
# Chat service
cd chat_service
pip install -r requirements.txt

# Message router
cd ../message_router
pip install -r requirements.txt

# Continue for other services...
```

2. **Start infrastructure services**
```bash
docker-compose up -d postgres redis rabbitmq minio
```

3. **Run services individually**
```bash
# Terminal 1: Chat Service
cd chat_service
python main.py

# Terminal 2: Message Router
cd message_router
python main.py

# Terminal 3: Delivery Service
cd delivery_service
python main.py

# Continue for AI and media services...
```

## 📡 API Documentation

### Authentication

#### Register
```http
POST /auth/register
Content-Type: application/json

{
  "username": "john_doe",
  "email": "john@example.com",
  "password": "securepassword"
}
```

#### Login
```http
POST /auth/login
Content-Type: application/json

{
  "username": "john_doe",
  "password": "securepassword"
}
```

### Chat Operations

#### Get User Chats
```http
GET /chats
Authorization: Bearer <token>
```

#### Create Chat
```http
POST /chats
Authorization: Bearer <token>
Content-Type: application/json

{
  "name": "My Group Chat",
  "is_group": true,
  "participant_ids": [2, 3, 4]
}
```

#### Get Chat Messages
```http
GET /chats/{chat_id}/messages?limit=50&offset=0
Authorization: Bearer <token>
```

#### Send Message
```http
POST /chats/{chat_id}/messages
Authorization: Bearer <token>
Content-Type: application/json

{
  "content": "Hello, world!",
  "message_type": "text"
}
```

### WebSocket Connection

Connect to WebSocket for real-time messaging:

```javascript
const ws = new WebSocket(`ws://localhost:8000/ws/${chatId}?token=${authToken}`);

// Send message
ws.send(JSON.stringify({
  type: "message",
  content: "Hello!",
  message_type: "text"
}));

// Send typing indicator
ws.send(JSON.stringify({
  type: "typing"
}));

// Stop typing
ws.send(JSON.stringify({
  type: "stop_typing"
}));
```

## 🔧 Configuration

### Environment Variables

```bash
# Database
DATABASE_URL=postgresql://postgres:password@localhost:5432/realtime_chat

# Redis
REDIS_URL=redis://localhost:6379
REDIS_DB=0

# RabbitMQ
RABBITMQ_URL=amqp://guest:guest@localhost:5672/

# MinIO
MINIO_ENDPOINT=localhost:9000
MINIO_ACCESS_KEY=minioadmin
MINIO_SECRET_KEY=minioadmin

# JWT
JWT_SECRET_KEY=your-super-secret-key
JWT_ACCESS_TOKEN_EXPIRE_MINUTES=30

# AI Services
OPENAI_API_KEY=your-openai-api-key
AZURE_CONTENT_MODERATOR_KEY=your-azure-key
AZURE_CONTENT_MODERATOR_ENDPOINT=your-azure-endpoint

# Media
MAX_FILE_SIZE=10485760  # 10MB
```

## 🧪 Testing

### Health Checks
```bash
# Check chat service health
curl http://localhost:8000/health

# Check RabbitMQ
curl http://localhost:15672/api/overview

# Check Redis
redis-cli ping
```

### API Testing
```bash
# Using curl
curl -X POST http://localhost:8000/auth/register \
  -H "Content-Type: application/json" \
  -d '{"username":"test","email":"test@example.com","password":"test123"}'

# Using httpie
http POST localhost:8000/auth/login username=test password=test123
```

## 🚀 Deployment

### Production Deployment

1. **Update docker-compose.yml for production**
```yaml
# Use specific image versions
# Configure proper volumes for data persistence
# Set up proper environment variables
# Configure reverse proxy (nginx/traefik)
```

2. **Security Configuration**
- Change default passwords
- Use proper SSL certificates
- Configure firewall rules
- Set up monitoring and logging

3. **Scaling**
```bash
# Scale chat service
docker-compose up --scale chat_service=3

# Scale AI services
docker-compose up --scale sentiment_service=2 --scale moderation_service=2
```

### Kubernetes Deployment

For Kubernetes deployment, create appropriate manifests for:
- Deployments for each service
- Services for internal communication
- Ingress for external access
- ConfigMaps and Secrets for configuration
- PersistentVolumes for data storage

## 📊 Monitoring & Observability

### Metrics
- Message throughput
- Response times
- Error rates
- Resource utilization

### Logging
- Structured logging with JSON format
- Centralized log collection (ELK stack recommended)
- Error tracking and alerting

### Health Checks
- Service health endpoints
- Database connectivity checks
- Message queue status
- External service availability

## 🔍 Troubleshooting

### Common Issues

1. **Services can't connect to RabbitMQ**
```bash
# Check RabbitMQ is running
docker-compose ps rabbitmq

# Check logs
docker-compose logs rabbitmq
```

2. **Database connection errors**
```bash
# Check PostgreSQL is running
docker-compose ps postgres

# Verify connection
docker-compose exec postgres psql -U postgres -d realtime_chat -c "SELECT 1;"
```

3. **Redis connection issues**
```bash
# Check Redis is running
docker-compose ps redis

# Test connection
docker-compose exec redis redis-cli ping
```

4. **WebSocket connection fails**
- Verify JWT token is valid
- Check if user is a chat participant
- Ensure WebSocket URL is correct

### Debug Mode

Enable debug logging by setting environment variables:
```bash
DEBUG=true
LOG_LEVEL=debug
```

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests
5. Submit a pull request

### Development Guidelines
- Follow PEP 8 for Python code
- Add type hints
- Write comprehensive tests
- Update documentation
- Use meaningful commit messages

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- FastAPI for the excellent web framework
- RabbitMQ for reliable message queuing
- Redis for high-performance caching
- PostgreSQL for robust data storage
- OpenAI for AI capabilities
- Docker for containerization

## 📞 Support

For support and questions:
- Create an issue on GitHub
- Check the troubleshooting section
- Review the API documentation

---

Built with ❤️ using modern microservices architecture
# microservices_chat_app
# microservices_chat_app
