# 13 · Snowflake equivalence

Local · 90 minutes · Prerequisite L08

Run `pytest tests/lesson_13 --data-report`. All three tests should pass when the vehicle database is available. The optional fleet test skips otherwise.

Implement `conform_star_to_snowflake(star)` using `ztm.lib.snowflake`. Keep the departure fact and its existing foreign keys. Normalize the location, route, operator, fleet, trip and calendar hierarchies shown in section 5 of the implementation brief. Expose `EDGES` mapping exceptional foreign key names to table names, and `benchmarks(model)` returning five grouped DataFrames keyed by attribute name. Compare counts and total delays by zone, stop type, agency, route type and route category. Check every key including the unknown member. Resolve absent parent stations to −1 and ensure the hierarchy terminates.

Source limitations matter. Zone names are a geographical proxy for municipality. No country or precise low-floor percentage can be inferred from vehicle brand and floor description. Leave those fields null. An absent fleet file should yield unknown model and manufacturer rows. Inspect the topology validity intervals attached to each trip.
