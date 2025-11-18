import json
import csv
import random
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

def generate_sample_events(num_records=10000):
    """Generate sample event data for testing"""
    
    event_types = ['purchase', 'login', 'view', 'add_to_cart', 'payment', 'refund']
    currencies = ['USD', 'EUR', 'GBP', 'JPY']
    devices = ['mobile', 'desktop', 'tablet']
    
    events = []
    for i in range(num_records):
        event = {
            'event_id': f"evt_{fake.uuid4()}",
            'user_id': f"user_{random.randint(1000, 9999)}",
            'event_type': random.choice(event_types),
            'event_timestamp': (datetime.now() - timedelta(days=random.randint(0, 30))).isoformat(),
            'amount': round(random.uniform(1.0, 1000.0), 2) if random.random() > 0.3 else None,
            'currency': random.choice(currencies) if random.random() > 0.3 else None,
            'device_type': random.choice(devices),
            'location': fake.country_code(),
            'ip_address': fake.ipv4(),
            'user_agent': fake.user_agent(),
            'session_id': f"session_{fake.uuid4()}",
            'page_url': fake.url(),
            'referrer': fake.url() if random.random() > 0.5 else None
        }
        events.append(event)
    
    return events

def save_sample_data():
    """Save sample data in multiple formats for testing"""
    
    # Generate sample data
    events = generate_sample_events(50000)  # 50K records for testing
    
    # Save as JSON
    with open('data/sample_events.json', 'w') as f:
        json.dump(events, f, indent=2)
    
    # Save as CSV
    with open('data/sample_events.csv', 'w', newline='') as f:
        if events:
            writer = csv.DictWriter(f, fieldnames=events[0].keys())
            writer.writeheader()
            writer.writerows(events)
    
    # Save as multiple files to simulate daily batches
    for day in range(7):
        daily_events = generate_sample_events(1000)
        date_str = (datetime.now() - timedelta(days=day)).strftime('%Y-%m-%d')
        filename = f'data/events_{date_str}.json'
        with open(filename, 'w') as f:
            json.dump(daily_events, f)
    
    print(f"Generated {len(events)} sample records")
    print("Files created: sample_events.json, sample_events.csv, and daily batch files")

if __name__ == "__main__":
    save_sample_data()