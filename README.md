# ✈️ TripLit – AI-Powered Travel Planner

**Plan smarter. Explore more. Travel better.**

TripLit is an AI-powered travel planning web application built with Flask that helps users discover destinations across India and create personalized travel itineraries.

Users can explore destinations, save their favorite places, create customized trips, receive AI-powered recommendations, optimize travel routes, and generate organized day-by-day itineraries.

---

## 🌟 Key Features

- 🗺️ **Destination Explorer** – Discover destinations across India by region and category.
- 🤖 **AI Travel Suggestions** – Get personalized destination recommendations using Google Gemini.
- ❤️ **Wishlist Management** – Save and manage favorite destinations.
- 🧳 **Personalized Trip Planning** – Create trips based on interests, travel pace, companions, and season.
- 🧠 **Automatic Trip Planning** – Generate destination suggestions using AI.
- 📍 **Location Verification** – Validate destinations using OpenStreetMap and Nominatim.
- 🚗 **Route Optimization** – Calculate travel distances and estimated travel times using OSRM.
- 📅 **Itinerary Generation** – Organize selected destinations into regions and travel days.
- 🔐 **User Authentication** – Session-based login and protected API endpoints.
- 🖼️ **Destination Information** – Retrieve destination images and descriptions using Wikipedia.

---

## 🛠️ Technology Stack

| Category | Technologies |
|---|---|
| Backend | Python, Flask |
| Frontend | HTML, CSS, JavaScript |
| Database | MySQL-compatible database |
| AI Integration | Google Gemini |
| Maps & Location | OpenStreetMap, Nominatim |
| Route Services | OSRM |
| Destination Information | Wikipedia |
| API Development | REST APIs |

---

## 🏗️ Application Architecture

```text
                  USER
                    |
                    v
             FLASK APPLICATION
                    |
          +---------+---------+
          |         |         |
          v         v         v
    Authentication Pages   REST APIs
                              |
                    +---------+---------+
                    |         |         |
                    v         v         v
               Trip Service  Location  AI Service
                             Service   (Gemini)
                    |         |         |
                    +---------+---------+
                              |
                    +---------+---------+
                    |         |         |
                    v         v         v
                  MySQL     OSRM    Wikipedia
                            |
                            v
                     Route Calculation
```

---

## 🔄 How TripLit Works

1. Explore available destinations.
2. Create a personalized trip.
3. Select travel preferences.
4. Choose manual or AI-assisted planning.
5. Receive destination recommendations.
6. Select preferred locations.
7. Calculate and optimize travel routes.
8. Finalize the trip.
9. Generate a day-by-day itinerary.

---

## 🗄️ Database Design

TripLit uses a relational database structure to manage users, destinations, trips, routes, and wishlists.

**Main database tables:**

- `users`
- `locations`
- `trips`
- `trip_regions`
- `trip_locations`
- `trip_route_plan`
- `trip_route_segments`
- `wishlist`

Foreign key relationships help maintain data consistency between related records.

---

## 🔐 Security

- Session-based authentication.
- Protected pages and API endpoints.
- Password hashing.
- Environment variables for sensitive credentials.
- Unauthorized API requests return appropriate HTTP status codes.

Sensitive information such as database passwords and API keys is stored in environment variables and excluded from version control.

---

## 💻 Installation & Setup

Follow these steps to run TripLit locally.

### 1. Clone the Repository

```bash
git clone https://github.com/Nishtha-Megha/Triplit.git
cd Triplit
```

### 2. Create a Virtual Environment

```bash
python -m venv venv
```

Activate it on Windows:

```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables

Create a `.env` file in the project root.

Add your configuration:

```env
SECRET_KEY=your_secret_key

DB_HOST=localhost
DB_PORT=3306
DB_USER=root
DB_PASSWORD=your_database_password
DB_NAME=triplit

GEMINI_API_KEY=your_gemini_api_key
```

Use your actual database credentials and API key. Never commit `.env` to GitHub.

### 5. Configure the Database

Create a MySQL database named:

```sql
CREATE DATABASE triplit;
```

Import your database schema and data into the database.

### 6. Run the Application

```bash
python run.py
```

Open your browser:

```text
http://127.0.0.1:5000
```

---

## ☁️ Deployment

TripLit is configured for cloud deployment using:

- **Web Hosting:** Render
- **Database Hosting:** TiDB Cloud (MySQL-compatible)

The application uses environment variables for cloud database credentials and secure database connectivity.

---

## 📚 What I Learned

Developing TripLit helped me gain practical experience in:

- Building a Flask-based web application.
- Designing relational databases using MySQL.
- Developing and integrating REST APIs.
- Implementing authentication and session management.
- Integrating Google Gemini AI into a web application.
- Working with third-party APIs.
- Implementing geolocation and route calculations.
- Connecting frontend interfaces with backend services.
- Deploying a full-stack application to cloud infrastructure.

---

## 🌐 Live Demo

🚀 **Explore CarpeDiem SportsHub:**  
[https://carpediem-web.onrender.com](https://carpediem-web.onrender.com)

## 👩‍💻 Developer

**Nishtha Megha**

Computer Engineering Student | Full Stack Development Enthusiast

- GitHub: [Nishtha-Megha](https://github.com/Nishtha-Megha)
- LinkedIn: [Connect with me](https://www.linkedin.com/in/nishtha-megha-228825378/)

---

⭐ If you find TripLit interesting, consider giving this repository a star!
