import pytest

import sqlite_shelve as ss


@pytest.fixture
def shop():
    with ss.Connection() as conn:
        users, orders = conn.table("users"), conn.table("orders")
        users.extend([{"uid": "u1", "city": "HK"}, {"uid": "u2", "city": "LDN"}, {"uid": "u3", "city": "HK"}])
        orders.extend([{"user": "u2", "total": 80}, {"user": "u1", "total": 30},
                       {"user": "u9", "total": 5}, {"user": "u1", "total": 10}])
        yield conn, orders, users


def pairs(join):
    return [tuple(row and row["id"] for row in match) for match in join]


def test_join_gives_pairs_of_whole_rows(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)
    assert pairs(j) == [(1, 2), (2, 1), (4, 1)] and len(j) == 3
    assert next(iter(j)) == ({"id": 1, "user": "u2", "total": 80}, {"id": 2, "uid": "u2", "city": "LDN"})
    assert "3 matches" in repr(j)


def test_filtering_uses_columns_of_either_side(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)
    assert pairs(j[users.city == "HK"]) == [(2, 1), (4, 1)]
    assert pairs(j[users.city == "HK"][orders.total > 20]) == [(2, 1)]
    assert pairs(j[(orders.id == users.id) | (orders.total == 80)]) == [(1, 2)]
    assert pairs(j[users.never_set == None]) == [(1, 2), (2, 1), (4, 1)]  # noqa: E711


def test_left_join_keeps_unmatched_rows(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid, how="left")
    assert pairs(j) == [(1, 2), (2, 1), (3, None), (4, 1)] and len(j) == 4
    assert pairs(j[users.id == None]) == [(3, None)]  # noqa: E711
    assert pairs(j[users.city != "LDN"]) == [(2, 1), (4, 1)]
    # a condition in on, instead, keeps every row of the first table
    assert pairs(orders.join(users, (orders.user == users.uid) & (users.city == "HK"), how="left")) == [
        (1, None), (2, 1), (3, None), (4, 1)]


def test_select(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)
    assert list(j.select(orders.total * 2, users.city)) == [(160, "LDN"), (60, "HK"), (20, "HK")]
    # values in select, on and the condition are bound in the right order
    k = orders.join(users, (orders.user == users.uid) & (orders.total > 15))[users.city == "HK"]
    assert list(k.select(orders.total + 1, users.uid)) == [(31, "u1")]


def test_joining_a_table_to_itself():
    with ss.Connection() as conn:
        staff, bosses = conn.table("emp"), conn.table("emp")
        staff.extend([{"name": "Ann"}, {"name": "Bob", "boss": 1}, {"name": "Cy", "boss": 2}])
        j = staff.join(bosses, staff.boss == bosses.id)
        assert list(j.select(staff.name, bosses.name)) == [("Bob", "Ann"), ("Cy", "Bob")]
        top = conn.table("emp")
        assert pairs(j.join(top, bosses.boss == top.id, how="left")) == [(2, 1, None), (3, 2, 1)]


def test_three_tables_and_awkward_names():
    with ss.Connection() as conn:
        a, b, c = conn.table('a "x"'), conn.table("select"), conn.table("A_2")
        a.append({"k y": 1}), b.append({"k y": 1, "from": 2}), c.append(z=2)
        j = a.join(b, a["k y"] == b["k y"]).join(c, b["from"] == c.z)
        assert pairs(j) == [(1, 1, 1)]
        # a generated alias must not clash with a real table's name
        d, e, f = conn.table("t"), conn.table("T"), conn.table("t_2")
        d.append(x=1), f.append(x=1)
        assert pairs(d.join(e, d.x == e.x).join(f, e.x == f.x)) == [(1, 1, 1)]


def test_joins_match_a_python_loop():
    with ss.Connection() as conn:
        a, b = conn.table("a"), conn.table("b")
        a.extend({"k": i * 7 % 13, "v": i % 5} for i in range(200))
        b.extend({"k": i * 3 % 17, "w": i % 4} for i in range(150))
        want = [(x["id"], y["id"]) for x in a for y in b if x["k"] == y["k"] and x["v"] > y["w"]]
        sel = a.join(b, a.k == b.k)[a.v > b.w]
        assert pairs(sel) == want
        for t in (a, b):  # the order stays the same whichever plan SQLite picks
            t.create_index("k")
            assert pairs(sel) == want
        assert len(sel) == len(want)


def test_sql_and_plan(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)[users.city == "O'Hare"]
    assert j.sql == ('SELECT "orders"."id", "orders"."user", "orders"."total", "users"."id", "users"."uid", '
                     '"users"."city" FROM "orders" JOIN "users" ON ("orders"."user" = "users"."uid") '
                     'WHERE ("users"."city" = \'O\'\'Hare\') ORDER BY +"orders"."id", +"users"."id"')
    assert not j.explain().uses_index  # a temporary, automatic index doesn't count
    users.create_index("uid")
    orders.create_index("user")
    assert j.explain().uses_index


def test_bad_joins(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)
    other = conn.table("other")
    with pytest.raises(ValueError, match="open it twice"):
        orders.join(orders, orders.id == orders.id)
    with pytest.raises(ValueError, match="'other' isn't part"):
        orders.join(users, orders.user == other.x)
    with pytest.raises(ValueError, match="'other' isn't part"):
        j[other.x == 1]
    with pytest.raises(ValueError, match="'other' isn't part"):
        j.select(orders.id, other.x)
    with pytest.raises(ValueError, match="use the one that was joined"):
        j[conn.table("users").city == "HK"]
    with pytest.raises(ValueError, match="how must be"):
        orders.join(users, orders.user == users.uid, how="right")
    with pytest.raises(ValueError, match="then filter"):
        j[users.city == "HK"].join(other, other.x == orders.id)
    with pytest.raises(TypeError, match="expression"):
        orders.join(users, "user")
    with pytest.raises(TypeError, match="conn.table"):
        orders.join([1], orders.user == 1)
    with pytest.raises(TypeError):
        j.select()
    with pytest.raises(TypeError):
        j["city"]
    with ss.Connection() as conn2:
        with pytest.raises(ValueError, match="same Connection"):
            orders.join(conn2.table("users"), orders.id == 1)


def test_joins_are_read_only(shop):
    conn, orders, users = shop
    j = orders.join(users, orders.user == users.uid)
    with pytest.raises(AttributeError, match="several tables"):
        j.paid = True
    with pytest.raises(TypeError):
        j[users.city == "HK"] = {"paid": True}
    assert orders.columns == ["user", "total"]


def test_read_only_tables_can_be_joined(shop):
    conn, _, _ = shop
    orders, users = conn.table("orders", mode="r"), conn.table("users", mode="r")
    assert len(orders.join(users, orders.user == users.uid)) == 3


def test_single_table_queries_still_take_another_objects_columns(shop):
    conn, orders, users = shop
    assert len(orders[conn.table("orders").total > 20]) == 2
