import json

from hyrax.datasets import PubSubStreamDataset

from hyrax_alerts.consumers.base_consumer import HyraxAlertsBaseConsumer


class HyraxPubSubConsumer(HyraxAlertsBaseConsumer, PubSubStreamDataset):
    """Base class for Hyrax Pub/Sub consumers.

    Works out of the box with any Google Pub/Sub topic whose messages are JSON objects.
    The topic, projects, credentials and subscription are set in the hyrax
    ``[data_set.PubSubStreamDataset]`` config.

    The required config fields in the data_request of the hyrax config are:
    - "dataset_class": "hyrax_alerts.consumers.pubsub_consumer.HyraxPubSubConsumer"
    + any other hyrax data_request fields.

    Every decoded alert also carries what Pub/Sub delivered alongside the payload, under
    the keys ``attributes``, ``message_id`` and ``publish_time``; see `_message_metadata`.
    Subclasses for other payload formats override `_decode` and should keep including it.
    """

    def __init__(self, config, data_location=None):
        """The __init__ for `PubSubStreamDataset` and `HyraxAlertsBaseConsumer`
        handle all of the functionality for this class. This class is primarily a convenience class that
        allows for the use of Pub/Sub streams with HyraxAlerts without needing to implement a custom consumer
        class.
        """
        HyraxAlertsBaseConsumer.__init__(self, config=config, data_location=data_location)
        PubSubStreamDataset.__init__(self, config=config, data_location=data_location)

    @staticmethod
    def _message_metadata(msg):
        """Collect what Pub/Sub delivers alongside a message's payload.

        Parameters
        ----------
        msg : google.pubsub_v1.types.PubsubMessage
            The incoming message.

        Returns
        -------
        dict
            ``attributes`` - dict of the string key/value pairs the publisher attached
            ``message_id`` - the id Pub/Sub assigned to this message, as a string
            ``publish_time`` - when Pub/Sub received the message, as an ISO 8601 string
        """
        return {
            "attributes": dict(msg.attributes),
            "message_id": msg.message_id,
            "publish_time": msg.publish_time.isoformat(),
        }

    def _decode(self, msg):
        """Decode the incoming message from the Pub/Sub data stream.

        Parameters
        ----------
        msg : google.pubsub_v1.types.PubsubMessage
            The incoming message, whose ``data`` is a JSON object.

        Returns
        -------
        dict
            The parsed JSON object, plus the message's ``attributes``, ``message_id`` and
            ``publish_time``.
        """
        return {**json.loads(msg.data), **self._message_metadata(msg)}

    def get_message_id(self, alert):
        """The id Pub/Sub assigned to the message that carried this alert."""
        return alert["message_id"]

    def get_publish_time(self, alert):
        """When Pub/Sub received the message that carried this alert (ISO 8601 string)."""
        return alert["publish_time"]
