import pytest


@pytest.mark.parametrize("expected", [True, False])
def test_simple_predict(client, repository, expected):
    repository.predict.return_value = expected
    response = client.post("/simple_predict", params={"item_id": 10})
    assert response.status_code == 200
    assert response.json() is expected
    assert repository.predict.await_args.args[0] == 10


def test_simple_predict_returns_404(client, repository):
    repository.predict.return_value = None
    response = client.post("/simple_predict", params={"item_id": 2**31 - 1})
    assert response.status_code == 404
    assert response.json() == {"detail": "Advertisement not found"}
    assert repository.predict.await_args.args[0] == 2**31 - 1


def test_simple_predict_handles_database_failure(client, repository):
    repository.predict.side_effect = RuntimeError("db secret")
    response = client.post("/simple_predict", params={"item_id": 10})
    assert response.status_code == 500
    assert response.json() == {"detail": "Internal server error"}


@pytest.mark.parametrize("invalid", ["false", 1])
def test_simple_predict_validates_result(client, repository, invalid):
    repository.predict.return_value = invalid
    assert client.post("/simple_predict", params={"item_id": 10}).status_code == 500


@pytest.mark.parametrize(
    "params",
    [
        {}, {"item_id": ""}, {"item_id": "null"}, {"item_id": "true"},
        {"item_id": "false"}, {"item_id": "abc"}, {"item_id": "1.5"},
        {"item_id": 0}, {"item_id": -1}, {"item_id": 2**31},
        {"item_id": "9" * 100},
    ],
)
def test_simple_predict_rejects_invalid_id(client, repository, params):
    response = client.post("/simple_predict", params=params)

    assert response.status_code == 400
    assert response.json()["detail"][0]["loc"] == ["query", "item_id"]
    repository.predict.assert_not_awaited()


def test_simple_predict_requires_id_in_query(client, repository):
    response = client.post("/simple_predict", json={"item_id": 10})

    assert response.status_code == 400
    repository.predict.assert_not_awaited()


def test_simple_predict_openapi(client):
    operation = client.get("/openapi.json").json()["paths"]["/simple_predict"]["post"]

    assert set(operation["responses"]) == {"200", "400", "404", "500", "503"}
    assert "requestBody" not in operation
    assert operation["parameters"][0]["name"] == "item_id"
    assert operation["parameters"][0]["in"] == "query"
    assert operation["parameters"][0]["required"] is True
    success_schema = operation["responses"]["200"]["content"]["application/json"]["schema"]
    assert success_schema["type"] == "boolean"
