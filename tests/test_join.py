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


# --- joins to shelves and documents ---------------------------------------------

@pytest.fixture
def site():
    with ss.Connection() as conn:
        pages, people, hits = conn.shelve("pages"), conn.documents("people"), conn.table("hits")
        pages.update({"/a": {1, 2}, "/b": None, "/unused": 0})
        people.update({"p1": {"email": "ann", "address": {"city": "HK"}}, "p2": {"email": "bob"}, "p3": [1]})
        hits.extend([{"url": "/b", "who": "ann"}, {"url": "/a", "who": "bob"},
                     {"url": "/new", "who": "cy"}, {"url": "/a", "who": "ann"}])
        yield conn, hits, pages, people


def test_join_to_a_shelf_gives_stored_values(site):
    conn, hits, pages, people = site
    j = hits.join(pages, hits.url == pages.key)
    assert [(h["id"], v) for h, v in j] == [(1, None), (2, {1, 2}), (4, {1, 2})] and len(j) == 3
    assert [h["id"] for h, _ in j[pages.key == "/a"]] == [2, 4]
    assert list(j.select(pages.key, hits.id)) == [("/b", 1), ("/a", 2), ("/a", 4)]


def test_left_join_finds_rows_with_nothing_stored(site):
    conn, hits, pages, people = site
    j = hits.join(pages, hits.url == pages.key, how="left")
    assert [h["url"] for h, _ in j[pages.key == None]] == ["/new"]  # noqa: E711  (not "/b", which stores None)
    assert [v for _, v in j] == [None, {1, 2}, None, {1, 2}]


def test_join_to_documents(site):
    conn, hits, pages, people = site
    j = hits.join(people, hits.who == people.field("email"))
    assert [(h["id"], d["email"]) for h, d in j] == [(1, "ann"), (2, "bob"), (4, "ann")]
    assert [h["id"] for h, _ in j[people.field("address.city") == "HK"]] == [1, 4]
    assert list(j.select(hits.id, people.key, people.field("address.city"))) == [
        (1, "p1", "HK"), (2, "p2", None), (4, "p1", "HK")]


def test_all_three_kinds_of_store_in_one_join(site):
    conn, hits, pages, people = site
    j = hits.join(pages, hits.url == pages.key).join(people, people.field("email") == hits.who)
    assert [(h["id"], v, d["email"]) for h, v, d in j] == [(1, None, "ann"), (2, {1, 2}, "bob"), (4, {1, 2}, "ann")]


def test_document_join_uses_the_field_index(site):
    conn, hits, pages, people = site
    index = people.create_index("email")
    plan = str(hits.join(people, hits.who == people.field("email"))[hits.id == 1].explain())
    assert index in plan


def test_objects_and_arrays_do_not_match_their_json_text():
    with ss.Connection() as conn:
        t, docs = conn.table("t"), conn.documents("d")
        t.extend([{"k": '{"a":1}'}, {"k": "[1]"}, {"k": "x"}, {"k": 1}])
        docs.update({"o": {"r": {"a": 1}}, "l": {"r": [1]}, "s": {"r": "x"}, "n": {"r": None}, "i": {"r": 1}})
        field = docs.field("r")
        for on in (t.k == field, field == t.k, t.k.isin([field]), field.isin([t.k])):
            assert list(t.join(docs, on).select(t.id, docs.key)) == [(3, "s"), (4, "i")]


def test_id_cannot_be_compared_with_a_key():
    with ss.Connection() as conn:
        t, shelf = conn.table("t"), conn.shelve("s")
        t.append(k="2")
        shelf["2"] = shelf["02"] = 0
        assert len(t.join(shelf, t.k == shelf.key)) == 1
        for on in (t.id == shelf.key, (shelf.key == t["id"]) & (t.k == "2"), ~(t.id != shelf.key)):
            with pytest.raises(TypeError, match="can't compare id"):
                t.join(shelf, on)
        with pytest.raises(TypeError, match="can't compare id"):
            t.join(shelf, t.k == shelf.key)[t.id == shelf.key]


def test_without_json_functions_keys_still_join():
    with ss.Connection(sql_json=False) as conn:
        t, docs = conn.table("t"), conn.documents("d")
        t.append(k="a")
        docs["a"] = {"x": 1}
        assert [d for _, d in t.join(docs, t.k == docs.key)] == [{"x": 1}]
        with pytest.raises(ss.JsonUnavailableError, match="Join on .key"):
            docs.field("x")


def test_bad_shelf_joins(site):
    conn, hits, pages, people = site
    with pytest.raises(TypeError, match="only work in a join"):
        list(hits[pages.key == "/a"])
    with pytest.raises(ValueError, match="isn't part"):
        hits.join(pages, hits.who == people.field("email"))
    with pytest.raises(ValueError, match="invalid field"):
        people.field("a'b")
    with pytest.raises(ValueError, match="use the one that was joined"):
        hits.join(pages, hits.url == conn.shelve("pages").key)


def test_a_shelf_stored_with_awkward_names_joins():
    with ss.Connection() as conn:
        t, shelf = conn.table("T"), conn.shelve('my "pages"')
        t.append(url="/a")
        shelf["/a"] = 1
        assert [v for _, v in t.join(shelf, t.url == shelf.key)] == [1]


def test_values_changed_while_looping(site):
    conn, hits, pages, people = site
    seen = []
    for hit, page in hits.join(pages, hits.url == pages.key):
        seen.append((hit["id"], page))
        pages["/a"] = "new"
        if hit["id"] == 2:
            del pages["/a"]
    assert seen == [(1, None), (2, "new")]  # the match for id 4 is gone


def test_matmul_gives_the_same_matches_as_join(shop):
    conn, orders, users = shop
    j = (orders @ users)[orders.user == users.uid]
    k = orders.join(users, orders.user == users.uid)
    assert list(j) == list(k) and pairs(j) == [(1, 2), (2, 1), (4, 1)]
    assert len(j) == 3 and "3 matches" in repr(j)
    assert pairs(j[users.city == "HK"]) == pairs((orders @ users)[(orders.user == users.uid) & (users.city == "HK")])
    assert list(j[orders.total > 15].select(orders.total + 1, users.city)) == [(81, "LDN"), (31, "HK")]
    assert conn._conn.execute(j.sql).fetchall() == conn._conn.execute(k.sql).fetchall()


def test_matmul_uses_the_same_plan_as_join(shop):
    conn, orders, users = shop
    users.create_index("uid")
    orders.create_index("user")
    j = (orders @ users)[orders.user == users.uid][users.city == "HK"]
    k = orders.join(users, orders.user == users.uid)[users.city == "HK"]
    assert j.explain().uses_index and j.explain().plan == k.explain().plan


def test_matmul_with_several_stores(site):
    conn, hits, pages, people = site
    logs = conn.table("logs")
    logs.append(hit=1, who="x")
    expected = [m[0]["id"] for m in hits.join(pages, hits.url == pages.key)]
    j = (hits @ pages)[hits.url == pages.key]
    assert expected and [m[0]["id"] for m in j] == expected
    assert list(j) == list(hits.join(pages, hits.url == pages.key))
    three = (hits @ pages @ logs)[(hits.url == pages.key) & (logs.hit == hits.id)]
    assert list(three) == list(hits.join(pages, hits.url == pages.key).join(logs, logs.hit == hits.id))


def test_matmul_joins_a_table_to_itself():
    with ss.Connection() as conn:
        staff, bosses = conn.table("emp"), conn.table("emp")
        staff.extend([{"name": "Ann"}, {"name": "Bob", "boss": 1}])
        assert [(a["name"], b["name"]) for a, b in (staff @ bosses)[staff.boss == bosses.id]] == [("Bob", "Ann")]


def test_matmul_with_join(shop):
    conn, orders, users = shop
    notes = conn.table("notes")
    notes.append(city="HK", text="n")
    both = (orders @ users).join(notes, users.city == notes.city, how="left")[orders.user == users.uid]
    assert pairs(both) == [(1, 2, None), (2, 1, 1), (4, 1, 1)]
    assert pairs((orders.join(users, orders.user == users.uid) @ notes)[notes.city == users.city]) == [(2, 1, 1), (4, 1, 1)]
    # the condition can also be in a later join
    assert len((orders @ users).join(notes, (orders.user == users.uid) & (users.city == notes.city))) == 2


def test_matmul_needs_a_condition(shop):
    conn, orders, users = shop
    notes = conn.table("notes")
    j = orders @ users
    assert "needs a condition" in repr(j)
    for use in (len, list, lambda j: list(iter(j)), lambda j: j.sql, lambda j: j.explain(),
                lambda j: j.select(orders.total), lambda j: list(j[orders.total > 5])):
        with pytest.raises(TypeError, match="which rows of 'users' match"):
            use(j)
    with pytest.raises(TypeError, match="which rows of 'notes' match"):
        list((orders @ users @ notes)[orders.user == users.uid])


def test_bad_matmul(shop):
    conn, orders, users = shop
    for bad in (5, "users", users[users.city == "HK"], orders @ users):
        with pytest.raises(TypeError, match="unsupported operand"):
            orders @ bad
    with pytest.raises(TypeError, match="unsupported operand"):
        conn.shelve("s") @ orders
    with pytest.raises(ValueError, match="open it twice"):
        orders @ orders
    with pytest.raises(ValueError, match="then filter"):
        (orders @ users)[orders.user == users.uid] @ conn.table("notes")
    with pytest.raises(ValueError, match="isn't part of this join"):
        (orders @ users)[orders.user == conn.table("notes").x]
    with ss.Connection() as other, pytest.raises(ValueError, match="same Connection"):
        orders @ other.table("users")
