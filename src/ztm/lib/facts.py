"""Conform natural keys to current members at a single snapshot boundary."""
KEYS = {'stop': ['stop_id'], 'route': ['route_id'], 'trip': ['route_id', 'trip_id'], 'vehicle': ['vehicle_id'], 'date': ['service_date'], 'time_of_day': ['minute']}

def lookups(frame, dims):
    raise NotImplementedError

def departure_fact(departures, dims):
    raise NotImplementedError

def other_facts(positions, plan, dims):
    raise NotImplementedError
