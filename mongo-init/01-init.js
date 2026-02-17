db = db.getSiblingDB('analytics');

db.createCollection('daily_active_users');
db.daily_active_users.createIndex({ event_date: 1 }, { unique: true });

db.createCollection('top_pages_last_7d');
db.top_pages_last_7d.createIndex({ page: 1 });
