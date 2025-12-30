from fastapi import FastAPI, Depends, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import create_engine, Column, String, Integer, ForeignKey, func, select
from sqlalchemy.orm import sessionmaker, Session, declarative_base
import uvicorn

app = FastAPI(title="Analytics Service API", version="1.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

DATABASE_URL = "postgresql://postgres:IvlevaJulia2005@localhost:5432/survey_db" 

engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class Vote(Base):  # ✅ Добавлена модель Vote
    __tablename__ = "votes"
    id = Column(String(36), primary_key=True)
    option_id = Column(String(36), ForeignKey("options.id"))

class VoteStat(Base):
    __tablename__ = "vote_stats"
    option_id = Column(String(36), primary_key=True)
    count = Column(Integer, default=0)

Base.metadata.create_all(bind=engine)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

@app.get("/analytics/{option_id}")
async def get_vote_count(option_id: str, db: Session = Depends(get_db)):  
    result = db.query(func.count(Vote.id)).filter(Vote.option_id == option_id).scalar() or 0  
    return {"count": int(result)}

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8003)
