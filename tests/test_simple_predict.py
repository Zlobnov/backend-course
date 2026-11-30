import asyncpg
import pytest
from httpx import ASGITransport, AsyncClient

from database import get_connection, get_database_url
from main import app
from repositories.postgres import ItemRepository, UserRepository
from schemas import Advertisement


pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend():
    return "asyncio"


@pytest.fixture
async def connection():
    conn = await asyncpg.connect(get_database_url())
    transaction = conn.transaction()
    await transaction.start()
    try:
        yield conn
    finally:
        await transaction.rollback()
        await conn.close()


@pytest.fixture
async def client(connection, monkeypatch):
    async def test_connection():
        return connection

    monkeypatch.setitem(app.dependency_overrides, get_connection, test_connection)
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
        yield http


@pytest.fixture
def create_ad(connection):
    async def create(verified, images_qty):
        seller_id = await UserRepository(connection).create("Иван", "Петров", verified, 2)
        item_id = await ItemRepository(connection).create(
            seller_id, "Велосипед", "Городской велосипед", 3, images_qty
        )
        return Advertisement(
            seller_id=seller_id, item_id=item_id, is_verified_seller=verified,
            name="Велосипед", description="Городской велосипед", category=3,
            images_qty=images_qty,
        )

    return create


async def test_repositories_create_and_read(connection, create_ad):
    await create_ad(False, 0)
    ad = await create_ad(True, 4)

    seller = await connection.fetchrow(
        "SELECT first_name, last_name, is_verified, violations_qty FROM users WHERE id = $1",
        ad.seller_id,
    )
    assert tuple(seller) == ("Иван", "Петров", True, 2)
    assert await ItemRepository(connection).get_for_prediction(ad.item_id) == ad


async def test_item_requires_existing_seller(connection):
    seller_id = await UserRepository(connection).create("Иван", "Петров", False, 0)
    await connection.execute("DELETE FROM users WHERE id = $1", seller_id)
    with pytest.raises(asyncpg.ForeignKeyViolationError):
        await ItemRepository(connection).create(seller_id, "Товар", "Описание", 1, 0)


@pytest.mark.parametrize(
    ("verified", "images_qty", "expected"),
    [(False, 0, True), (False, 2, False), (True, 0, False), (True, 2, False)],
)
async def test_simple_predict(client, create_ad, verified, images_qty, expected):
    ad = await create_ad(verified, images_qty)
    response = await client.post("/simple_predict", params={"item_id": ad.item_id})
    assert response.status_code == 200
    assert response.json() is expected


async def test_missing_item(client, connection, create_ad):
    ad = await create_ad(False, 0)
    await connection.execute("DELETE FROM advertisements WHERE id = $1", ad.item_id)
    response = await client.post("/simple_predict", params={"item_id": ad.item_id})
    assert response.status_code == 404


@pytest.mark.parametrize("value", [None, "", "abc", "true", "1.5", "0", "-1", "2147483648"])
async def test_invalid_item_id(client, value):
    params = {} if value is None else {"item_id": value}
    response = await client.post("/simple_predict", params=params)
    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
