def assert_recompute_agrees(left, right):
    assert set(left.columns) == set(right.columns)
    right = right.select(*left.columns)
    assert left.exceptAll(right).unionByName(right.exceptAll(left)).isEmpty()
