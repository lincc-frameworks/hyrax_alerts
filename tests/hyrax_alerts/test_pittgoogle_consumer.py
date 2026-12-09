"""Tests for the Pub/Sub consumers' decoding of messages and their attributes.

No test here touches Google Cloud. Messages are real ``PubsubMessage`` objects built in
memory and handed straight to ``_decode``; for the batching test a FakeSubscriber stands
in for ``google.cloud.pubsub_v1.SubscriberClient``.

Pitt-Google publishes LSST alerts in the Confluent wire format: a zero byte, a 4-byte
schema id (1101 for schema v11_1), then a schemaless Avro datum. The fixture below builds
such a message from the schema that ``pittgoogle-client`` ships.
"""

import datetime
import io
import json
from types import SimpleNamespace

import fastavro
import hyrax
import numpy as np
import pittgoogle
import pytest
from fastavro.utils import generate_one
from google.api_core.exceptions import DeadlineExceeded
from google.pubsub_v1.types import PubsubMessage
from hyrax.datasets.streaming_data_provider import StreamingDataProvider
from hyrax_alerts.consumers.pittgoogle_consumer import PittGoogleConsumer, PittGoogleLsstConsumer
from hyrax_alerts.consumers.pubsub_consumer import HyraxPubSubConsumer

# Confluent wire format header for LSST alert schema v11_1.
LSST_V11_1_HEADER = b"\x00" + (1101).to_bytes(4, "big")

PUBLISH_TIME = datetime.datetime(2026, 12, 9, 15, 49, 22, tzinfo=datetime.UTC)

ATTRIBUTES = {
    "schema_version": "v11_1",
    "diaObject_diaObjectId": "170019696262250510",
    "diaSource_diaSourceId": "170644275324256272",
    "n_previous_detections": "2",
    "healpix9": "2196616",
    "healpix19": "2303319455304",
    "healpix29": "2415205501165408551",
    "kafka.timestamp": "1757145492393",
}


def _lsst_alert():
    """Build an LSST v11_1 alert record with known values in the fields the getters read."""
    schema = pittgoogle.Schemas.get("lsst", alert_bytes=LSST_V11_1_HEADER).definition
    alert = generate_one(schema)

    alert["diaSourceId"] = 170644275324256272
    alert["diaSource"].update(
        diaSourceId=170644275324256272,
        diaObjectId=170019696262250510,
        ra=60.5,
        dec=-50.25,
        midpointMjdTai=61230.5,
        band="r",
        psfFlux=2459.5,
        psfFluxErr=223.5,
        scienceFlux=None,
        snr=10.5,
        reliability=0.75,
    )
    previous = generate_one(schema)["diaSource"]
    alert["prvDiaSources"] = [
        {**previous, "band": "g", "midpointMjdTai": 61088.5, "psfFlux": 100.5, "psfFluxErr": 10.5},
        {**previous, "band": None, "midpointMjdTai": 61090.5, "psfFlux": None, "psfFluxErr": 20.5},
    ]
    alert["prvDiaForcedSources"] = None
    return schema, alert


def _lsst_message():
    """Serialize `_lsst_alert` the way Pitt-Google publishes it."""
    schema, alert = _lsst_alert()
    payload = io.BytesIO()
    fastavro.schemaless_writer(payload, schema, alert)
    return PubsubMessage(
        data=LSST_V11_1_HEADER + payload.getvalue(),
        attributes=ATTRIBUTES,
        message_id="23673401873758450",
        publish_time=PUBLISH_TIME,
    )


def _config(batch_size=2):
    """Build a hyrax config pointing at a made-up Pitt-Google topic."""
    h = hyrax.Hyrax()
    h.config["data_loader"]["batch_size"] = batch_size
    ds_config = h.config["data_set"]["PubSubStreamDataset"]
    ds_config["topic_name"] = "lsst-loop"
    ds_config["topic_projectid"] = "pitt-alert-broker"
    ds_config["user_projectid"] = "my-project"
    h.config["hyrax_alerts"] = {
        "reject_output_root": False,
        "consumer": {"PittGoogleConsumer": {"schema_name": "lsst"}},
    }
    return h.config


class FakeSubscriber:
    """Hands out queued messages, then raises DeadlineExceeded on every later pull."""

    def __init__(self, messages, on_exhausted):
        self._messages = [SimpleNamespace(ack_id=f"ack{i}", message=m) for i, m in enumerate(messages)]
        self._on_exhausted = on_exhausted
        self.acked = []

    def pull(self, subscription, max_messages, timeout):
        """Drain up to max_messages queued messages."""
        if not self._messages:
            self._on_exhausted()
            raise DeadlineExceeded("no messages")
        drained, self._messages = self._messages[:max_messages], self._messages[max_messages:]
        return SimpleNamespace(received_messages=drained)

    def acknowledge(self, subscription, ack_ids):
        """Record an acknowledged batch."""
        self.acked.extend(ack_ids)

    def close(self):
        """Nothing to release."""


def test_pubsub_consumer_decodes_json_and_keeps_message_metadata():
    """The generic consumer parses JSON and adds what Pub/Sub delivered alongside it."""
    consumer = HyraxPubSubConsumer(_config())
    msg = PubsubMessage(
        data=json.dumps({"id": "a", "flux": 1.5}).encode(),
        attributes={"origin": "test"},
        message_id="42",
        publish_time=PUBLISH_TIME,
    )

    alert = consumer._decode(msg)

    assert alert == {
        "id": "a",
        "flux": 1.5,
        "attributes": {"origin": "test"},
        "message_id": "42",
        "publish_time": "2026-12-09T15:49:22+00:00",
    }
    assert consumer.get_message_id(alert) == "42"
    assert consumer.get_publish_time(alert) == "2026-12-09T15:49:22+00:00"


def test_pittgoogle_consumer_decodes_lsst_alert_and_attributes():
    """A Confluent-framed LSST alert decodes to the packet dict plus the attributes."""
    consumer = PittGoogleConsumer(_config())

    alert = consumer._decode(_lsst_message())

    assert alert["diaSourceId"] == 170644275324256272
    assert alert["diaSource"]["band"] == "r"
    assert len(alert["prvDiaSources"]) == 2
    assert alert["attributes"] == ATTRIBUTES
    assert alert["message_id"] == "23673401873758450"
    assert alert["publish_time"] == "2026-12-09T15:49:22+00:00"


def test_pittgoogle_consumer_rejects_a_payload_of_the_wrong_survey():
    """A message that does not match ``schema_name`` raises rather than decoding to junk."""
    config = _config()
    config["hyrax_alerts"]["consumer"]["PittGoogleConsumer"]["schema_name"] = "ztf"
    consumer = PittGoogleConsumer(config)

    with pytest.raises(ValueError):
        consumer._decode(_lsst_message())


def test_lsst_getters_read_the_packet_and_the_attributes():
    """Scalar getters return ids as strings, nulls as NaN and attributes as numbers."""
    consumer = PittGoogleLsstConsumer(_config())
    alert = consumer._decode(_lsst_message())

    assert consumer.get_diaObjectId(alert) == "170019696262250510"
    assert consumer.get_diaSourceId(alert) == "170644275324256272"
    assert consumer.get_diaSource_ra(alert) == 60.5
    assert consumer.get_diaSource_band(alert) == "r"
    assert consumer.get_diaSource_psfFlux(alert) == 2459.5
    assert np.isnan(consumer.get_diaSource_scienceFlux(alert))

    assert consumer.get_schema_version(alert) == "v11_1"
    assert consumer.get_n_previous_detections(alert) == 2
    assert consumer.get_healpix9(alert) == 2196616
    assert consumer.get_healpix29(alert) == 2415205501165408551
    assert consumer.get_kafka_timestamp(alert) == 1757145492393


def test_lsst_light_curve_getters_handle_nulls_and_missing_lists():
    """Light curves come back as arrays: null floats as NaN, a null list as empty."""
    consumer = PittGoogleLsstConsumer(_config())
    alert = consumer._decode(_lsst_message())

    np.testing.assert_array_equal(consumer.get_prvDiaSources_band(alert), ["g", ""])
    np.testing.assert_array_equal(consumer.get_prvDiaSources_midpointMjdTai(alert), [61088.5, 61090.5])
    np.testing.assert_array_equal(consumer.get_prvDiaSources_psfFlux(alert), [100.5, np.nan])
    assert consumer.get_prvDiaForcedSources_psfFlux(alert).shape == (0,)


def test_lsst_alerts_flow_through_the_provider_into_a_collated_batch(monkeypatch):
    """With no ``fields`` requested, every getter is pulled, structured and collated."""
    request = {
        "data": {
            "dataset_class": "hyrax_alerts.consumers.pittgoogle_consumer.PittGoogleLsstConsumer",
            "primary_id_field": "diaObjectId",
        }
    }
    provider = StreamingDataProvider(_config(), request)
    stream = provider._stream
    client = FakeSubscriber([_lsst_message(), _lsst_message(), _lsst_message()], on_exhausted=stream.stop)
    monkeypatch.setattr(stream, "_make_client", lambda: client)

    batches = [provider.collate(batch) for batch in provider]

    assert [len(batch["object_id"]) for batch in batches] == [2, 1]
    assert client.acked == ["ack0", "ack1", "ack2"]

    data = batches[0]["data"]
    assert list(batches[0]["object_id"]) == ["170019696262250510"] * 2
    assert data["prvDiaSources_psfFlux"].shape == (2, 2)
    np.testing.assert_array_equal(data["prvDiaSources_psfFlux_mask"], [[1, 1], [1, 1]])
    np.testing.assert_array_equal(data["prvDiaSources_band"], [["g", ""], ["g", ""]])
    assert data["prvDiaForcedSources_psfFlux"].shape == (2, 0)
    np.testing.assert_array_equal(data["healpix19"], [2303319455304] * 2)
    assert list(data["schema_version"]) == ["v11_1"] * 2
