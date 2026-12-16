def assert_deployment(name, dashboard_warehouse, expected_warehouse, rows):
    assert name.startswith("[dev ")
    assert dashboard_warehouse == expected_warehouse
    assert rows and int(rows[0][0]) >= 0
