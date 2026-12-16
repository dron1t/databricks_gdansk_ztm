"""Normalize repeated attributes. Hold the fact grain and dimension SKs fixed."""
EDGES = {f'{k}_sk': f'dim_{k}_sf' for k in ('stop', 'vehicle', 'trip', 'route', 'agency')}
EDGES.update(parent_station_sk='dim_stop_sf', date_sk='dim_calendar')

def conform_star_to_snowflake(star):
    raise NotImplementedError

def benchmarks(model):
    raise NotImplementedError
