"""
Real-time Chat Service with FastAPI and WebSocket support
"""
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Depends, HTTPException, status
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy.orm import Session
from typing import List, Dict, Optional
import json
import asyncio
from datetime import datetime, timedelta
import jwt
from passlib.context import CryptContext
import sys
import os

# Add the parent directory to the path to import common modules
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from common.config import settings
from common.db import get_db, User, Chat, Message, ChatParticipant, create_tables
from common.redis import redis_client, chat_cache
from common.rabbitmq import message_router
from pydantic import BaseModel

# Initialize FastAPI app
app = FastAPI(title="Real-time Chat Service", version="1.0.0")

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # Configure this for production
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Security
security = HTTPBearer()
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")

# WebSocket connection manager
class ConnectionManager:
    def __init__(self):
        self.active_connections: Dict[int, List[WebSocket]] = {}
        self.user_connections: Dict[int, List[WebSocket]] = {}
    
    async def connect(self, websocket: WebSocket, user_id: int, chat_id: int):
        await websocket.accept()
        
        # Add to chat connections
        if chat_id not in self.active_connections:
            self.active_connections[chat_id] = []
        self.active_connections[chat_id].append(websocket)
        
        # Add to user connections
        if user_id not in self.user_connections:
            self.user_connections[user_id] = []
        self.user_connections[user_id].append(websocket)
        
        # Update online status in cache
        chat_cache.cache_user_online_status(user_id, True)
        chat_cache.add_user_to_chat(chat_id, user_id)
    
    def disconnect(self, websocket: WebSocket, user_id: int, chat_id: int):
        # Remove from chat connections
        if chat_id in self.active_connections:
            if websocket in self.active_connections[chat_id]:
                self.active_connections[chat_id].remove(websocket)
        
        # Remove from user connections
        if user_id in self.user_connections:
            if websocket in self.user_connections[user_id]:
                self.user_connections[user_id].remove(websocket)
                
                # If no more connections for this user, set offline
                if not self.user_connections[user_id]:
                    chat_cache.cache_user_online_status(user_id, False)
                    chat_cache.remove_user_from_chat(chat_id, user_id)
    
    async def send_personal_message(self, message: str, websocket: WebSocket):
        await websocket.send_text(message)
    
    async def send_to_chat(self, message: dict, chat_id: int):
        if chat_id in self.active_connections:
            for connection in self.active_connections[chat_id]:
                try:
                    await connection.send_text(json.dumps(message))
                except:
                    # Remove broken connections
                    self.active_connections[chat_id].remove(connection)
    
    async def send_to_user(self, message: dict, user_id: int):
        if user_id in self.user_connections:
            for connection in self.user_connections[user_id]:
                try:
                    await connection.send_text(json.dumps(message))
                except:
                    # Remove broken connections
                    self.user_connections[user_id].remove(connection)

manager = ConnectionManager()

# Pydantic models
class UserCreate(BaseModel):
    username: str
    email: str
    password: str

class UserLogin(BaseModel):
    username: str
    password: str

class MessageCreate(BaseModel):
    chat_id: int
    content: str
    message_type: str = "text"
    media_url: Optional[str] = None

class ChatCreate(BaseModel):
    name: Optional[str] = None
    is_group: bool = False
    participant_ids: List[int]

class MessageResponse(BaseModel):
    id: int
    chat_id: int
    sender_id: int
    content: str
    message_type: str
    media_url: Optional[str]
    created_at: datetime
    sender_username: str

# Auth utilities
def create_access_token(data: dict, expires_delta: Optional[timedelta] = None):
    to_encode = data.copy()
    if expires_delta:
        expire = datetime.utcnow() + expires_delta
    else:
        expire = datetime.utcnow() + timedelta(minutes=15)
    to_encode.update({"exp": expire})
    encoded_jwt = jwt.encode(to_encode, settings.JWT_SECRET_KEY, algorithm=settings.JWT_ALGORITHM)
    return encoded_jwt

def verify_password(plain_password, hashed_password):
    return pwd_context.verify(plain_password, hashed_password)

def get_password_hash(password):
    return pwd_context.hash(password)

def get_current_user(credentials: HTTPAuthorizationCredentials = Depends(security), db: Session = Depends(get_db)):
    try:
        payload = jwt.decode(credentials.credentials, settings.JWT_SECRET_KEY, algorithms=[settings.JWT_ALGORITHM])
        username: str = payload.get("sub")
        if username is None:
            raise HTTPException(status_code=401, detail="Invalid authentication credentials")
    except jwt.PyJWTError:
        raise HTTPException(status_code=401, detail="Invalid authentication credentials")
    
    user = db.query(User).filter(User.username == username).first()
    if user is None:
        raise HTTPException(status_code=401, detail="User not found")
    return user

# API Routes
@app.get("/")
async def root():
    return {"message": "Real-time Chat Service API"}

@app.post("/auth/register")
async def register(user_data: UserCreate, db: Session = Depends(get_db)):
    # Check if user exists
    db_user = db.query(User).filter(
        (User.username == user_data.username) | (User.email == user_data.email)
    ).first()
    if db_user:
        raise HTTPException(status_code=400, detail="Username or email already registered")
    
    # Create new user
    hashed_password = get_password_hash(user_data.password)
    db_user = User(
        username=user_data.username,
        email=user_data.email,
        password_hash=hashed_password
    )
    db.add(db_user)
    db.commit()
    db.refresh(db_user)
    
    # Create access token
    access_token_expires = timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES)
    access_token = create_access_token(
        data={"sub": db_user.username}, expires_delta=access_token_expires
    )
    
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": {
            "id": db_user.id,
            "username": db_user.username,
            "email": db_user.email
        }
    }

@app.post("/auth/login")
async def login(user_data: UserLogin, db: Session = Depends(get_db)):
    user = db.query(User).filter(User.username == user_data.username).first()
    if not user or not verify_password(user_data.password, user.password_hash):
        raise HTTPException(status_code=401, detail="Incorrect username or password")
    
    access_token_expires = timedelta(minutes=settings.JWT_ACCESS_TOKEN_EXPIRE_MINUTES)
    access_token = create_access_token(
        data={"sub": user.username}, expires_delta=access_token_expires
    )
    
    return {
        "access_token": access_token,
        "token_type": "bearer",
        "user": {
            "id": user.id,
            "username": user.username,
            "email": user.email
        }
    }

@app.get("/chats")
async def get_user_chats(current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    # Get user's chats
    chats = db.query(Chat).join(ChatParticipant).filter(
        ChatParticipant.user_id == current_user.id
    ).all()
    
    return [
        {
            "id": chat.id,
            "name": chat.name,
            "is_group": chat.is_group,
            "created_at": chat.created_at,
            "updated_at": chat.updated_at
        }
        for chat in chats
    ]

@app.post("/chats")
async def create_chat(chat_data: ChatCreate, current_user: User = Depends(get_current_user), db: Session = Depends(get_db)):
    # Create new chat
    db_chat = Chat(
        name=chat_data.name,
        is_group=chat_data.is_group
    )
    db.add(db_chat)
    db.commit()
    db.refresh(db_chat)
    
    # Add participants
    participants = [current_user.id] + chat_data.participant_ids
    for user_id in set(participants):  # Remove duplicates
        participant = ChatParticipant(chat_id=db_chat.id, user_id=user_id)
        db.add(participant)
    
    db.commit()
    
    return {
        "id": db_chat.id,
        "name": db_chat.name,
        "is_group": db_chat.is_group,
        "created_at": db_chat.created_at
    }

@app.get("/chats/{chat_id}/messages")
async def get_chat_messages(
    chat_id: int, 
    limit: int = 50,
    offset: int = 0,
    current_user: User = Depends(get_current_user), 
    db: Session = Depends(get_db)
):
    # Check if user is participant
    participant = db.query(ChatParticipant).filter(
        ChatParticipant.chat_id == chat_id,
        ChatParticipant.user_id == current_user.id
    ).first()
    
    if not participant:
        raise HTTPException(status_code=403, detail="Not authorized to access this chat")
    
    # Get messages from cache first
    cached_messages = chat_cache.get_recent_messages(chat_id, limit)
    if cached_messages:
        return cached_messages
    
    # Get messages from database
    messages = db.query(Message).join(User).filter(
        Message.chat_id == chat_id,
        Message.is_deleted == False
    ).order_by(Message.created_at.desc()).offset(offset).limit(limit).all()
    
    message_list = [
        {
            "id": msg.id,
            "chat_id": msg.chat_id,
            "sender_id": msg.sender_id,
            "content": msg.content,
            "message_type": msg.message_type,
            "media_url": msg.media_url,
            "created_at": msg.created_at.isoformat(),
            "sender_username": msg.sender.username,
            "sentiment_score": msg.sentiment_score
        }
        for msg in reversed(messages)
    ]
    
    # Cache messages
    chat_cache.cache_recent_messages(chat_id, message_list)
    
    return message_list

@app.post("/chats/{chat_id}/messages")
async def send_message(
    chat_id: int,
    message_data: MessageCreate,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db)
):
    # Check if user is participant
    participant = db.query(ChatParticipant).filter(
        ChatParticipant.chat_id == chat_id,
        ChatParticipant.user_id == current_user.id
    ).first()
    
    if not participant:
        raise HTTPException(status_code=403, detail="Not authorized to send messages to this chat")
    
    # Create message
    db_message = Message(
        chat_id=chat_id,
        sender_id=current_user.id,
        content=message_data.content,
        message_type=message_data.message_type,
        media_url=message_data.media_url
    )
    db.add(db_message)
    db.commit()
    db.refresh(db_message)
    
    # Prepare message for broadcasting
    message_dict = {
        "id": db_message.id,
        "chat_id": db_message.chat_id,
        "sender_id": db_message.sender_id,
        "content": db_message.content,
        "message_type": db_message.message_type,
        "media_url": db_message.media_url,
        "created_at": db_message.created_at.isoformat(),
        "sender_username": current_user.username,
        "event_type": "new_message"
    }
    
    # Send to message router for processing
    message_router.route_new_message(message_dict)
    
    # Add to cache
    chat_cache.add_message_to_cache(chat_id, message_dict)
    
    # Broadcast to connected clients
    await manager.send_to_chat(message_dict, chat_id)
    
    return message_dict

# WebSocket endpoint
@app.websocket("/ws/{chat_id}")
async def websocket_endpoint(websocket: WebSocket, chat_id: int, token: str, db: Session = Depends(get_db)):
    try:
        # Verify token
        payload = jwt.decode(token, settings.JWT_SECRET_KEY, algorithms=[settings.JWT_ALGORITHM])
        username: str = payload.get("sub")
        user = db.query(User).filter(User.username == username).first()
        if not user:
            await websocket.close(code=1008)
            return
        
        # Check if user is participant
        participant = db.query(ChatParticipant).filter(
            ChatParticipant.chat_id == chat_id,
            ChatParticipant.user_id == user.id
        ).first()
        
        if not participant:
            await websocket.close(code=1008)
            return
        
        await manager.connect(websocket, user.id, chat_id)
        
        try:
            while True:
                data = await websocket.receive_text()
                message_data = json.loads(data)
                
                if message_data.get("type") == "typing":
                    # Handle typing indicator
                    chat_cache.cache_user_typing(chat_id, user.id)
                    await manager.send_to_chat({
                        "event_type": "typing",
                        "user_id": user.id,
                        "username": user.username,
                        "chat_id": chat_id
                    }, chat_id)
                
                elif message_data.get("type") == "stop_typing":
                    # Handle stop typing
                    await manager.send_to_chat({
                        "event_type": "stop_typing",
                        "user_id": user.id,
                        "username": user.username,
                        "chat_id": chat_id
                    }, chat_id)
                
                elif message_data.get("type") == "message":
                    # Handle new message
                    await send_message(
                        chat_id,
                        MessageCreate(
                            chat_id=chat_id,
                            content=message_data.get("content", ""),
                            message_type=message_data.get("message_type", "text"),
                            media_url=message_data.get("media_url")
                        ),
                        user,
                        db
                    )
                
        except WebSocketDisconnect:
            manager.disconnect(websocket, user.id, chat_id)
            
    except Exception as e:
        print(f"WebSocket error: {e}")
        await websocket.close(code=1011)

# Health check
@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "timestamp": datetime.utcnow().isoformat(),
        "redis_connected": redis_client.ping(),
        "database_connected": True  # Add proper DB health check
    }

# Initialize database tables on startup
@app.on_event("startup")
async def startup_event():
    create_tables()
    print("Chat service started successfully!")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=settings.CHAT_SERVICE_PORT)
