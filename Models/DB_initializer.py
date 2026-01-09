from datetime import datetime

from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from sqlalchemy import String, Float, create_engine, DateTime


# Базовый класс
class Base(DeclarativeBase):
    pass

# Модель
class WeatherData(Base):
    __tablename__ = 'weather'
    id: Mapped[int] = mapped_column(primary_key=True)
    city: Mapped[str] = mapped_column(String(50))
    temperature: Mapped[float] = mapped_column(Float)
    feels_like: Mapped[float] = mapped_column(Float)
    humidity: Mapped[float] = mapped_column(Float)
    timestamp: Mapped[datetime] = mapped_column(DateTime, default=datetime.now())

# Engine для PostgreSQL
engine = create_engine('postgresql+psycopg2://weather_user:weather_pass@localhost:5433/weather', echo=True)

# Создание таблицы
def init_db():
    Base.metadata.create_all(engine)

# Вызов функции
init_db()
