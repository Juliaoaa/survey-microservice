import pika
import json
import logging
from sqlalchemy import create_engine, Column, String, Integer, Text, text
from sqlalchemy.orm import sessionmaker, declarative_base

# Windows UTF-8 logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler('survey_consumer.log', encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

DATABASE_URL = "postgresql://postgres:IvlevaJulia2005@localhost:5432/survey_db"
engine = create_engine(DATABASE_URL)
SessionLocal = sessionmaker(bind=engine)
Base = declarative_base()

class SurveyVoteStat(Base):
    __tablename__ = "survey_vote_stats"
    option_id = Column(String(36), primary_key=True)
    option_text = Column(Text)
    question_text = Column(Text)
    survey_title = Column(Text)
    count = Column(Integer, default=0)

Base.metadata.create_all(bind=engine)

def callback(ch, method, properties, body):
    try:
        message = json.loads(body.decode())
        event_type = message.get('event')
        data = message.get('data', {})
        
        logger.info(f"🎉 Получено: {event_type}")
        
        if event_type == 'VoteCreated':
            survey_id = data.get('survey_id')
            user_email = data.get('user_email')
            option_id = data.get('option_id')
            
            db = SessionLocal()
        
            result = db.execute(text("""
                SELECT 
                    s.title as survey_title,
                    q.text as question_text,
                    o.text as option_text
                FROM votes v
                JOIN options o ON v.option_id = o.id
                JOIN questions q ON o.question_id = q.id
                JOIN surveys s ON q.survey_id = s.id
                WHERE v.option_id = :option_id AND v.survey_id = :survey_id
                LIMIT 1
            """), {"option_id": option_id, "survey_id": survey_id}).first()
            
            survey_title = result.survey_title if result else "Неизвестный опрос"
            question_text = result.question_text if result else "Неизвестный вопрос"
            option_text = result.option_text if result else "Неизвестный вариант"
            
            logger.info(f"   👤 {user_email}")
            logger.info(f"   📊 '{option_text}' (вопрос: '{question_text}')")
            logger.info(f"   🎯 Опрос: '{survey_title}'")

            stat = db.query(SurveyVoteStat).filter(SurveyVoteStat.option_id == option_id).first()
            if not stat:
                stat = SurveyVoteStat(
                    option_id=option_id,
                    option_text=option_text,
                    question_text=question_text,
                    survey_title=survey_title,
                    count=1
                )
                db.add(stat)
            else:
                stat.count += 1
                stat.option_text = option_text  
                stat.question_text = question_text
                stat.survey_title = survey_title
            
            db.commit()
            logger.info(f"   ✅ Счетчик: {stat.count}")
            db.close()
        
        ch.basic_ack(delivery_tag=method.delivery_tag)
        
    except Exception as e:
        logger.error(f"❌ Ошибка: {e}")
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

connection = pika.BlockingConnection(pika.ConnectionParameters('localhost'))
channel = connection.channel()
channel.exchange_declare(exchange='authevents', exchange_type='fanout')

result = channel.queue_declare(queue='', exclusive=True)
queue_name = result.method.queue
channel.queue_bind(exchange='authevents', queue=queue_name)
channel.basic_qos(prefetch_count=1)

print("🎉 Survey Consumer: Готов к голосам... (Ctrl+C)")
channel.basic_consume(queue=queue_name, on_message_callback=callback)
channel.start_consuming()
