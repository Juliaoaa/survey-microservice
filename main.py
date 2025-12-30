import asyncio
from fastapi import FastAPI, Depends, HTTPException, Header
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession, async_sessionmaker, AsyncAttrs
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship, selectinload
from sqlalchemy import String, Boolean, DateTime, ForeignKey, Integer, Text, select, func, and_, case
from sqlalchemy.sql import func as sql_func  
from datetime import datetime, timezone
import uuid
import uvicorn
import aio_pika
import json
from typing import List, Optional, AsyncGenerator

app = FastAPI(title="Survey Service API v3.0", version="3.0.0")

app.add_middleware(
    CORSMiddleware, 
    allow_origins=["*"], 
    allow_credentials=True, 
    allow_methods=["*"], 
    allow_headers=["*"]
)

DATABASE_URL = "postgresql+asyncpg://postgres:IvlevaJulia2005@localhost:5432/survey_db"
engine = create_async_engine(DATABASE_URL, echo=True)
AsyncSessionLocal = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)

class Base(AsyncAttrs, DeclarativeBase):
    pass

class Survey(Base):
    __tablename__ = "surveys"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    owner_id: Mapped[str] = mapped_column(String(36), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())
    questions: Mapped[list["Question"]] = relationship("Question", back_populates="survey", cascade="all, delete-orphan")

class Question(Base):
    __tablename__ = "questions"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    survey_id: Mapped[str] = mapped_column(ForeignKey("surveys.id"), nullable=False)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    position: Mapped[int] = mapped_column(Integer, default=0)
    survey: Mapped["Survey"] = relationship("Survey", back_populates="questions")
    options: Mapped[list["Option"]] = relationship("Option", back_populates="question", cascade="all, delete-orphan")

class Option(Base):
    __tablename__ = "options"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    question_id: Mapped[str] = mapped_column(ForeignKey("questions.id"), nullable=False)
    text: Mapped[str] = mapped_column(String(255), nullable=False)
    question: Mapped["Question"] = relationship("Question", back_populates="options")

class Vote(Base):
    __tablename__ = "votes"
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    survey_id: Mapped[str] = mapped_column(ForeignKey("surveys.id"), nullable=False)
    question_id: Mapped[str] = mapped_column(ForeignKey("questions.id"), nullable=False)
    user_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    user_email: Mapped[Optional[str]] = mapped_column(Text, nullable=True)
    option_id: Mapped[str] = mapped_column(ForeignKey("options.id"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())

class OptionBase(BaseModel):
    text: str

class QuestionBase(BaseModel):
    text: str
    options: List[OptionBase]

class SurveyCreate(BaseModel):
    title: str
    description: Optional[str] = None
    questions: List[QuestionBase]

class VoteCreate(BaseModel):
    question_id: str
    option_id: str
    user_id: str  # EMAIL!

class OptionOut(BaseModel):
    id: str
    text: str

class QuestionOut(BaseModel):
    id: str
    text: str
    options: List[OptionOut]

class SurveyOut(BaseModel):
    id: str
    title: str
    description: Optional[str]
    is_active: bool
    owner_id: str
    questions: List[QuestionOut]

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    session = AsyncSessionLocal()
    try:
        yield session
    finally:
        await session.close()

async def publish_event(event_type: str, data: dict):
    try:
        connection = await aio_pika.connect_robust("amqp://guest:guest@localhost/")
        async with connection:
            channel = await connection.channel()
            exchange = await channel.declare_exchange('authevents', aio_pika.ExchangeType.FANOUT)
            await exchange.publish(
                aio_pika.Message(body=json.dumps({'event': event_type, 'data': data}).encode()),
                routing_key=''
            )
        print(f"🚀 RabbitMQ: {event_type}")
    except Exception as e:
        print(f"❌ RabbitMQ: {e}")

@app.on_event("startup")
async def startup():
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)

@app.post("/surveys/", status_code=201)
async def create_survey(survey: SurveyCreate, owner_id: str = "test-user-id", db: AsyncSession = Depends(get_db)):
    print(f"🔍 Создание: {survey.title}")
    db_survey = Survey(title=survey.title, description=survey.description, owner_id=owner_id)
    db.add(db_survey)
    await db.flush()
    
    for i, q_data in enumerate(survey.questions):
        db_question = Question(survey_id=db_survey.id, text=q_data.text, position=i)
        db.add(db_question)
        await db.flush()
        for opt_data in q_data.options:
            db_option = Option(question_id=db_question.id, text=opt_data.text)
            db.add(db_option)
    
    await db.commit()
    print(f"✅ Создан: {db_survey.id}")
    return {"message": "Опрос создан", "id": db_survey.id}

@app.get("/surveys/", response_model=List[SurveyOut])
async def list_surveys(db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(Survey).where(Survey.is_active == True).options(selectinload(Survey.questions).selectinload(Question.options))
    )
    return result.scalars().all()

@app.get("/surveys/{survey_id}", response_model=SurveyOut)
async def get_survey(survey_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        select(Survey).where(Survey.id == survey_id).options(selectinload(Survey.questions).selectinload(Question.options))
    )
    survey = result.scalars().one_or_none()
    if not survey:
        raise HTTPException(status_code=404, detail="Опрос не найден")
    return survey

@app.post("/surveys/{survey_id}/vote")
async def vote(survey_id: str, vote_data: VoteCreate, authorization: Optional[str] = Header(None), db: AsyncSession = Depends(get_db)):
    user_email = vote_data.user_id  
    user_id = authorization.replace("Bearer ", "") if authorization else vote_data.user_id
    
    print(f"🔍 Vote: EMAIL={user_email}, USER={user_id[:30]}...")
    

    existing_vote = await db.execute(
        select(Vote).where(and_(Vote.survey_id == survey_id, Vote.user_id == user_id))
    )
    if existing_vote.scalar_one_or_none():
        raise HTTPException(status_code=400, detail="Вы уже голосовали!")

    new_vote = Vote(
        survey_id=survey_id,
        question_id=vote_data.question_id,
        user_id=user_id,
        user_email=user_email,
        option_id=vote_data.option_id
    )
    db.add(new_vote)
    await db.commit()
    
    print(f"✅ Vote saved: {user_email}")
    
    await publish_event("VoteCreated", {
        "survey_id": survey_id, 
        "user_email": user_email,
        "option_id": vote_data.option_id  
    })
    
    return {"message": "Голос принят!", "vote_id": new_vote.id}


@app.delete("/surveys/{survey_id}")
async def delete_survey(survey_id: str, db: AsyncSession = Depends(get_db)):
    survey = await db.execute(select(Survey).where(Survey.id == survey_id))
    survey = survey.scalar_one_or_none()
    if not survey:
        raise HTTPException(status_code=404, detail="Опрос не найден")
    survey.is_active = False
    await db.commit()
    return {"message": "Опрос удалён"}

@app.get("/surveys/{survey_id}/stats")
async def get_survey_stats(survey_id: str, db: AsyncSession = Depends(get_db)):
    print(f"🔍 Stats для опроса: {survey_id}")
    
    try:
        votes_result = await db.execute(
            select(Vote.option_id, Vote.user_email)
            .where(Vote.survey_id == survey_id)
        )
        votes = votes_result.fetchall()
        print(f"📊 Голосов найдено: {len(votes)}")
        
        from collections import defaultdict
        votes_by_option = defaultdict(list)
        for row in votes:
            option_id = str(row[0])
            email = row[1]
            if email and email.strip():
                votes_by_option[option_id].append(email.strip())
        
        options_result = await db.execute(
            select(Option.id, Option.text)
            .join(Question, Question.id == Option.question_id)
            .join(Survey, Survey.id == Question.survey_id)
            .where(Survey.id == survey_id)
        )
        options = options_result.fetchall()
        print(f"📊 Опций найдено: {len(options)}")
        
        stats = []
        for row in options:
            option_id = str(row[0])
            users = votes_by_option.get(option_id, [])
            stats.append({
                "option_id": option_id,
                "user_count": len(users),
                "users": users[:10]
            })
        
        print(f"✅ Stats готово: {len(stats)} опций, голосов: {sum(s['user_count'] for s in stats)}")
        return stats
        
    except Exception as e:
        print(f"❌ Stats ОШИБКА: {e}")
        return []






if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8002)
