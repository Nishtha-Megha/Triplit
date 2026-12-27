
import os
from dotenv import load_dotenv

load_dotenv()

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

class Config:
    SECRET_KEY = os.getenv('SECRET_KEY', 'triplit-default-secret')

    DB_HOST = os.getenv('DB_HOST', 'localhost')
    DB_PORT = int(os.getenv('DB_PORT', 3306))
    DB_USER = os.getenv('DB_USER', 'root')
    DB_PASSWORD = os.getenv('DB_PASSWORD', '')
    DB_NAME = os.getenv('DB_NAME', 'triplit')

    # TiDB SSL certificate
    DB_SSL_CA = os.getenv(
        'DB_SSL_CA',
        os.path.join(BASE_DIR, 'isrgrootx1.pem')
    )

    GEMINI_API_KEY = os.getenv('GEMINI_API_KEY', '')
    