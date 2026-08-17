## ✈️ Triplit — AI-Powered Travel Planner

**Triplit** is a Flask-based travel-planning application that helps users discover destinations across India and create personalized travel itineraries.

Users can explore destinations, save favorites, create trips, receive **AI-powered destination suggestions**, select places, optimize travel routes, and generate a finalized day-by-day itinerary.

### ✨ Key Features

* 🗺️ **Destination Explorer** — Discover Indian destinations by region and category
* 🤖 **AI Travel Suggestions** — Uses Google Gemini to recommend and normalize destinations
* ❤️ **Wishlist** — Save favorite destinations for future trips
* 🧳 **Trip Planning** — Create trips based on regions, travel pace, companions, season, and interests
* 🧠 **Automatic Planning** — Generate trips automatically using AI recommendations
* 📍 **Location Verification** — Validates destinations using OpenStreetMap/Nominatim
* 🚗 **Route Optimization** — Calculates distances and travel times using OSRM
* 📅 **Itinerary Generation** — Organizes selected destinations into regions and travel days
* 🔐 **Authentication** — Session-based user login and protected API endpoints
* 🖼️ **Destination Information** — Fetches images and descriptions from Wikipedia

### 🛠️ Tech Stack

**Backend**

* Python
* Flask
* REST APIs

**Frontend**

* HTML
* CSS
* JavaScript

**Database**

* MySQL

**AI & APIs**

* Google Gemini
* OpenStreetMap / Nominatim
* OSRM
* Wikipedia

### 🏗️ Architecture

```text
User
 │
 ▼
Flask Web Application
 │
 ├── Authentication
 │
 ├── Page Routes
 │
 └── REST APIs
       │
       ├── Trip Service
       ├── Location Service
       ├── Gemini AI
       ├── OpenStreetMap
       ├── OSRM
       └── Wikipedia
              │
              ▼
           MySQL
```

### 🔄 Trip Planning Flow

```text
Explore Destinations
        ↓
Create Trip
        ↓
Choose Preferences
        ↓
Manual / AI Planning
        ↓
Get Destination Suggestions
        ↓
Select Locations
        ↓
Optimize Route
        ↓
Finalize Trip
        ↓
Generate Itinerary
```

### 🗄️ Database

The application uses MySQL with relational tables for users, destinations, trips, selected locations, routes, and wishlists.

Main tables include:

* `users`
* `locations`
* `trips`
* `trip_regions`
* `trip_locations`
* `trip_route_plan`
* `trip_route_segments`
* `wishlist`

### 🔐 Security

* Session-based authentication
* Protected pages and API endpoints
* Password hashing
* Environment variables for API credentials
* Unauthorized API requests return appropriate `401` responses

> **Note:** API keys and other secrets should always be stored in `.env` and excluded from Git using `.gitignore`.

### 🚀 What I Learned

Building Triplit helped me gain practical experience with:

* Flask application architecture
* REST API development
* MySQL database design
* Authentication and sessions
* AI API integration
* Third-party API integration
* Geolocation and route calculations
* Route optimization algorithms
* Frontend–backend communication
* Building a complete end-to-end web application
