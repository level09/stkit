"""Pure rendering functions for scaffold templates.

Each function takes a name (snake_case) and returns the file content as a string.
No filesystem I/O here -- keeps this fully unit-testable.
"""

from string import Template


def _t(src: str, **kwargs) -> str:
    return Template(src).substitute(**kwargs)


def _cls(name: str) -> str:
    return "".join(w.capitalize() for w in name.split("_"))


def plural(name: str) -> str:
    """English plural of a singular snake_case name: invoice_line -> invoice_lines."""
    if name.endswith(("s", "x", "z", "ch", "sh")):
        return name + "es"
    if name.endswith("y") and name[-2:-1] not in "aeiou":
        return name[:-1] + "ies"
    return name + "s"


def render_init(name: str, package: str) -> str:
    return _t(
        '''\
"""$title: blueprint, model, page, and sidebar entry."""

from $package.$name.views import bp_$name


def init_app(app):
    app.register_blueprint(bp_$name)
    app.navigation.append(
        {
            "title": "$plural_title",
            "icon": "ti ti-table",
            "to": "/$plural/",
            "role": "admin",
        }
    )
''',
        name=name,
        package=package,
        title=name.replace("_", " ").title(),
        plural=plural(name),
        plural_title=plural(name).replace("_", " ").title(),
    )


def render_seed(name: str, package: str) -> str:
    cls = _cls(name)
    words = name.replace("_", " ")
    return _t(
        '''\
"""Sample rows. `stk db seed` adds them; `stk smoke` renders every page with them."""


async def run(session):
    from $package.$name.models import $cls

    session.add_all($cls(name=f"Sample $words {n}") for n in range(1, 4))
''',
        package=package,
        name=name,
        cls=cls,
        words=words,
    )


def render_models(name: str) -> str:
    cls = _cls(name)
    return _t(
        '''\
"""Models for $name blueprint."""

import dataclasses
from datetime import datetime

from sqlalchemy import Column, DateTime, Integer, String
from stk.extensions import Base


@dataclasses.dataclass
class $cls(Base):
    __tablename__ = "$name"

    id = Column(Integer, primary_key=True)
    name = Column(String(255), nullable=False)
    description = Column(String(1024), nullable=True)
    created_at = Column(DateTime, default=datetime.now, nullable=False)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now, nullable=False)

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "created_at": self.created_at.isoformat() if self.created_at else None,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }

    async def from_dict(self, data: dict) -> "$cls":
        self.name = data.get("name", self.name)
        self.description = data.get("description", self.description)
        return self

    def __repr__(self) -> str:
        return f"<$cls {self.id}: {self.name}>"
''',
        name=name,
        cls=cls,
    )


def render_views(name: str, package: str) -> str:
    cls = _cls(name)
    plural_name = plural(name)
    # Pre-compute all function names to avoid string.Template misparses
    fn_page = f"{plural_name}_page"
    fn_list = f"api_{plural_name}_list"
    fn_create = f"api_{name}_create"
    fn_update = f"api_{name}_update"
    fn_delete = f"api_{name}_delete"
    return _t(
        '''\
"""Views for $name blueprint."""

import json
import logging

from quart import Blueprint, Response, g, render_template, request
from quart_security import auth_required, current_user, roles_required
from sqlalchemy import func, select
from stk.user.models import Activity
from stk.utils.listing import sort_by

from $package.$name.models import $cls

log = logging.getLogger(__name__)

bp_$name = Blueprint("$name", __name__)

PER_PAGE = 25


@bp_$name.before_request
@auth_required("session")
@roles_required("admin")
async def before_request():
    pass


@bp_$name.get("/$plural/")
async def $fn_page():
    return await render_template("$name/index.html")


@bp_$name.get("/api/$plural")
async def $fn_list():
    page = request.args.get("page", 1, type=int)
    per_page = request.args.get("per_page", PER_PAGE, type=int)
    search = request.args.get("search", "").strip()

    query = select($cls)
    count_query = select(func.count()).select_from($cls)

    if search:
        query = query.where($cls.name.ilike(f"%{search}%"))
        count_query = count_query.where($cls.name.ilike(f"%{search}%"))

    total = (await g.db_session.execute(count_query)).scalar()
    query = sort_by(
        query, {"name": $cls.name, "description": $cls.description}, $cls.id
    )
    result = await g.db_session.execute(
        query.offset((page - 1) * per_page).limit(per_page)
    )
    items = [item.to_dict() for item in result.scalars().all()]

    return Response(
        json.dumps({"items": items, "total": total, "perPage": per_page}),
        content_type="application/json",
    )


@bp_$name.post("/api/$name/")
async def $fn_create():
    json_data = await request.json
    item_data = json_data.get("item", {})
    item = $cls()
    await item.from_dict(item_data)
    g.db_session.add(item)
    try:
        await g.db_session.flush()
        await Activity.register(current_user.id, "$cls Create", item.to_dict())
        await g.db_session.commit()
        return {"message": "$cls successfully created!"}
    except Exception:
        await g.db_session.rollback()
        log.exception("Error creating $name")
        return {"message": "Error creating $name"}, 412


@bp_$name.post("/api/$name/<int:id>")
async def $fn_update(id):
    item = await g.db_session.get($cls, id)
    if item is None:
        return {"message": "$cls not found"}, 404
    json_data = await request.json
    item_data = json_data.get("item", {})
    old_data = item.to_dict()
    try:
        await item.from_dict(item_data)
        await g.db_session.flush()
        await Activity.register(
            current_user.id,
            "$cls Update",
            {"old": old_data, "new": item.to_dict()},
        )
        await g.db_session.commit()
        return {"message": "$cls successfully updated!"}
    except Exception:
        await g.db_session.rollback()
        log.exception("Error updating $name")
        return {"message": "Error updating $name"}, 412


@bp_$name.route("/api/$name/<int:id>", methods=["DELETE"])
async def $fn_delete(id):
    item = await g.db_session.get($cls, id)
    if item is None:
        return {"message": "$cls not found"}, 404
    old_data = item.to_dict()
    try:
        await g.db_session.delete(item)
        await Activity.register(current_user.id, "$cls Delete", old_data)
        await g.db_session.commit()
        return {"message": "$cls successfully deleted!"}
    except Exception:
        await g.db_session.rollback()
        log.exception("Error deleting $name")
        return {"message": "Error deleting $name"}, 412
''',
        name=name,
        package=package,
        cls=cls,
        plural=plural_name,
        fn_page=fn_page,
        fn_list=fn_list,
        fn_create=fn_create,
        fn_update=fn_update,
        fn_delete=fn_delete,
    )


def render_tests(name: str, package: str, app_module: str) -> str:
    return _t(
        '''\
"""Who can reach $words, and what is stored. Change these with the feature.

When a row gets an owner, also test that another user gets a 404 for it:
https://docs.stkit.dev/json-api/#tests
"""

import re
import unittest

import stk.extensions as ext
from sqlalchemy import select
from stk.testing import migrated_app, signed_in_client
from stk.user.models import Role, User

from $app_module import Config, extensions
from $package.$name.views import bp_$name

ITEM = {"name": "First"}  # the least a valid row needs


class $test_class(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        # The test client calls localhost, which a public URL would refuse.
        self.app = self.enterContext(
            migrated_app("$app_module", Config, extensions, STK_PUBLIC_URL=None)
        )

    async def asyncSetUp(self):
        async with ext.async_session_factory() as db:
            role = await db.scalar(select(Role).where(Role.name == "admin"))
            db.add_all(
                [
                    User(email="staff@example.com", password="unused", active=True),
                    User(
                        email="admin@example.com",
                        password="unused",
                        active=True,
                        roles=[role or Role(name="admin")],
                    ),
                ]
            )
            await db.commit()
        self.admin = await signed_in_client(self.app, "admin@example.com")

    async def rows(self):
        response = await self.admin.get("/api/$plural")
        self.assertEqual(response.status_code, 200)
        return (await response.get_json())["items"]

    async def test_a_visitor_has_to_sign_in(self):
        visitor = self.app.test_client()
        page = await visitor.get("/$plural/")
        self.assertEqual(page.status_code, 302)
        self.assertRegex(page.location, r"/login(\\?|$$)")
        self.assertEqual((await visitor.get("/api/$plural")).status_code, 401)

    async def test_every_route_refuses_a_user_who_is_not_an_admin(self):
        # Reads the routes from the app, so one you add is tested too.
        staff = await signed_in_client(self.app, "staff@example.com")
        rules = [
            rule
            for rule in self.app.url_map.iter_rules()
            if rule.endpoint.startswith(f"{bp_$name.name}.")
        ]
        self.assertTrue(rules)
        for rule in rules:
            url = re.sub("<[^>]+>", "1", rule.rule)
            for method in rule.methods - {"HEAD", "OPTIONS"}:
                with self.subTest(method=method, url=url):
                    response = await staff.open(url, method=method, json={"item": ITEM})
                    self.assertEqual(response.status_code, 403)

    async def test_an_admin_creates_edits_and_deletes(self):
        self.assertEqual((await self.admin.get("/$plural/")).status_code, 200)

        created = await self.admin.post("/api/$name/", json={"item": ITEM})
        self.assertEqual(created.status_code, 200)
        [row] = await self.rows()
        self.assertEqual(row["name"], "First")

        url = f"/api/$name/{row['id']}"
        edited = await self.admin.post(url, json={"item": ITEM | {"name": "Second"}})
        self.assertEqual(edited.status_code, 200)
        self.assertEqual([row["name"] for row in await self.rows()], ["Second"])

        self.assertEqual((await self.admin.delete(url)).status_code, 200)
        self.assertEqual(await self.rows(), [])

    async def test_a_row_without_a_name_is_refused(self):
        nameless = ITEM | {"name": None}
        response = await self.admin.post("/api/$name/", json={"item": nameless})
        self.assertIn(response.status_code, (400, 412))
        self.assertEqual(await self.rows(), [])
''',
        name=name,
        package=package,
        app_module=app_module,
        plural=plural(name),
        words=plural(name).replace("_", " "),
        test_class=f"{_cls(name)}Tests",
    )


def render_template_html(name: str) -> str:
    return _t(
        """\
{% extends "layout.html" %}
{% block content %}<page-view></page-view>{% endblock %}
{% block js %}
<script type="module">
    import page from "/static/$name/index.js";
    mountPage(page);
</script>
{% endblock %}
""",
        name=name,
    )


def render_page_js(name: str) -> str:
    title = name.replace("_", " ").title()
    plural_name = plural(name)
    # $$ is a literal $ to string.Template: $${x} reaches the page as ${x}.
    return _t(
        """\
// The $plural page: a Vue component (Options API), mounted by templates/$name/index.html.
export default {
    template: `
    <stk-page title="$plural_title" v-model:search="search">
        <template v-slot:actions>
            <v-btn @click="createItem" color="primary">
                <template v-slot:prepend><i class="ti ti-plus"></i></template>
                Add $title
            </v-btn>
        </template>

        <stk-table ref="table" url="/api/$plural" :headers="headers" :params="{search}" empty="No $plural yet">
            <template v-slot:item.actions="{ item }">
                <v-btn icon="ti ti-pencil" size="small" variant="text" title="Edit" aria-label="Edit" @click="editItem(item)"></v-btn>
                <v-btn icon="ti ti-trash" size="small" variant="text" title="Delete" aria-label="Delete" @click="deleteItem(item)"></v-btn>
            </template>
        </stk-table>
    </stk-page>

    <stk-dialog v-model="edialog" :title="eitem.id ? 'Edit $title' : 'New $title'" action="Save" @submit="saveItem">
        <v-text-field label="Name" v-model="eitem.name" required></v-text-field>
        <v-textarea label="Description" v-model="eitem.description" rows="3"></v-textarea>
    </stk-dialog>

    <v-snackbar size="small" class="d-flex" v-model="snackBar" rounded="pill" elevation="25">
        {{ snackMessage }}
        <template v-slot:actions>
            <v-btn @click="snackBar=false" icon="ti ti-x" class="ml-auto" size="small" variant="text"></v-btn>
        </template>
    </v-snackbar>
    `,

    data() {
        return {
            snackBar: false,
            snackMessage: "",
            search: "",
            headers: [
                {title: "Name", key: "name"},
                {title: "Description", key: "description"},
                {title: "", value: "actions", align: "end", cellProps: {class: "text-no-wrap"}},
            ],
            edialog: false,
            eitem: {},
        };
    },

    methods: {
        showSnack(message) {
            this.snackMessage = message;
            this.snackBar = true;
        },

        createItem() {
            this.eitem = {name: "", description: ""};
            this.edialog = true;
        },

        editItem(item) {
            this.eitem = {...item};
            this.edialog = true;
        },

        async saveItem() {
            this.edialog = false;
            await this.send(axios.post(`/api/$name/$${this.eitem.id || ""}`, {item: this.eitem}));
        },

        async deleteItem(item) {
            if (confirm("Are you sure?")) await this.send(axios.delete(`/api/$name/$${item.id}`));
        },

        async send(request) {
            try {
                const {data} = await request;
                this.showSnack(data.message);
                this.$$refs.table.refresh();
            } catch (error) {
                this.showSnack(error.response?.data?.message || "Error");
            }
        },
    },
};
""",
        name=name,
        title=title,
        plural=plural_name,
        plural_title=plural_name.replace("_", " ").title(),
    )
