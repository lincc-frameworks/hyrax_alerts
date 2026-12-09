# ruff: noqa: N802

import numpy as np
from hyrax.datasets.collate_utils import collate_as_1d_light_curve

from .fink_consumer import FinkLsstConsumer
from .pubsub_consumer import HyraxPubSubConsumer


class PittGoogleConsumer(HyraxPubSubConsumer):
    """A consumer for the Pitt-Google broker's Pub/Sub alert streams.

    Decoding is delegated to the ``pittgoogle-client`` package, which knows how each
    survey's alerts are serialized. Pick the survey with
    ``[hyrax_alerts.consumer.PittGoogleConsumer].schema_name`` ("lsst", "ztf", ...). The
    topic to read is set in the hyrax ``[data_set.PubSubStreamDataset]`` config, with
    ``topic_projectid = "pitt-alert-broker"``.

    This class provides only the decode step. Getters for a specific survey live in a
    subclass such as `PittGoogleLsstConsumer`.
    """

    def __init__(self, config, data_location=None):
        """Initialize the Pitt-Google consumer.

        Parameters
        ----------
        config : dict
            The configuration dictionary for the consumer.
        data_location : str, optional
            The location of the data stream. Defaults to None.
        """
        super().__init__(config=config, data_location=data_location)

        # Imported here so a missing package fails at startup rather than on the first
        # alert, where the stream would log it and skip every message.
        try:
            from pittgoogle import Alert
        except ImportError as err:
            raise ImportError(
                "PittGoogleConsumer requires the 'pittgoogle-client' package. "
                "Install it with `pip install pittgoogle-client`."
            ) from err
        self._alert_class = Alert

        self.schema_name = config["hyrax_alerts"]["consumer"]["PittGoogleConsumer"]["schema_name"]

    def _decode(self, msg):
        """Decode an incoming message from a Pitt-Google stream.

        Parameters
        ----------
        msg : google.pubsub_v1.types.PubsubMessage
            The incoming message to be decoded.

        Returns
        -------
        dict
            The alert packet as a dictionary, plus the message's ``attributes``,
            ``message_id`` and ``publish_time``. Pitt-Google fills ``attributes`` with
            values lifted out of the alert (ids, HEALPix indices, ...) so that
            subscriptions can filter on them; all of them are strings.
        """
        alert = self._alert_class.from_msg(msg, schema_name=self.schema_name)
        return {**alert.dict, **self._message_metadata(msg)}


class PittGoogleLsstConsumer(PittGoogleConsumer):
    """A consumer for Pitt-Google's LSST alert streams (e.g. ``lsst-alerts``, ``lsst-loop``).

    Adds getters for the most commonly used parts of the LSST alert packet, following the
    naming scheme ``get_<record>_<field>``:

    * ``diaObjectId`` and ``diaSourceId`` are strings; use one as ``primary_id_field``.
    * ``diaSource`` getters return one scalar for the detection that triggered the alert.
    * ``prvDiaSources`` and ``prvDiaForcedSources`` getters return a 1D numpy array with
      one entry per previous (forced) source, empty if there are none. Batches are padded
      and come with ``<field>_lengths`` and ``<field>_mask``.
    * The remaining getters expose the Pub/Sub message attributes Pitt-Google attaches.

    Everything else (``diaObject``, ``ssSource``, the FITS cutouts, the other ~100
    ``diaSource`` fields) stays in the decoded alert, where a ``pre_process`` function or
    a subclass can reach it.

    This consumer was written against LSST alert schema ``v11_1``.
    """

    # ==================== Getters ====================

    # --- getters: identifiers ---
    def get_diaObjectId(self, alert):
        """Unique identifier of the DiaObject this alert belongs to."""
        return str(alert["diaSource"]["diaObjectId"])

    def get_diaSourceId(self, alert):
        """Unique identifier of the DiaSource that triggered this alert."""
        return str(alert["diaSourceId"])

    # --- getters: diaSource ---
    def get_diaSource_ra(self, alert):
        """Right ascension coordinate of the center of this diaSource [deg]."""
        return alert["diaSource"]["ra"]

    def get_diaSource_dec(self, alert):
        """Declination coordinate of the center of this diaSource [deg]."""
        return alert["diaSource"]["dec"]

    def get_diaSource_midpointMjdTai(self, alert):
        """Effective mid-visit time for this diaSource, as MJD TAI."""
        return alert["diaSource"]["midpointMjdTai"]

    def get_diaSource_band(self, alert):
        """Filter band this source was observed with."""
        return alert["diaSource"]["band"]

    def get_diaSource_psfFlux(self, alert):
        """Point source model flux on the difference image [nJy]."""
        return self._float(alert["diaSource"]["psfFlux"])

    def get_diaSource_psfFluxErr(self, alert):
        """Uncertainty of psfFlux [nJy]."""
        return self._float(alert["diaSource"]["psfFluxErr"])

    def get_diaSource_scienceFlux(self, alert):
        """Forced photometry flux on the science image [nJy]."""
        return self._float(alert["diaSource"]["scienceFlux"])

    def get_diaSource_scienceFluxErr(self, alert):
        """Uncertainty of scienceFlux [nJy]."""
        return self._float(alert["diaSource"]["scienceFluxErr"])

    def get_diaSource_snr(self, alert):
        """Signal-to-noise ratio at which this source was detected in the difference image."""
        return self._float(alert["diaSource"]["snr"])

    def get_diaSource_reliability(self, alert):
        """Real/bogus score (0...1) that this source is astrophysical."""
        return self._float(alert["diaSource"]["reliability"])

    # --- getters: prvDiaSources ---
    def get_prvDiaSources_band(self, alert):
        """Filter band of each previous detection."""
        return self._light_curve(alert, "prvDiaSources", "band", np.str_, null_value="")

    def get_prvDiaSources_midpointMjdTai(self, alert):
        """Effective mid-visit time of each previous detection, as MJD TAI."""
        return self._light_curve(alert, "prvDiaSources", "midpointMjdTai", np.float64)

    def get_prvDiaSources_psfFlux(self, alert):
        """Point source model flux of each previous detection [nJy]."""
        return self._light_curve(alert, "prvDiaSources", "psfFlux", np.float32)

    def get_prvDiaSources_psfFluxErr(self, alert):
        """Uncertainty of psfFlux for each previous detection [nJy]."""
        return self._light_curve(alert, "prvDiaSources", "psfFluxErr", np.float32)

    # --- getters: prvDiaForcedSources ---
    def get_prvDiaForcedSources_band(self, alert):
        """Filter band of each forced-photometry measurement."""
        return self._light_curve(alert, "prvDiaForcedSources", "band", np.str_, null_value="")

    def get_prvDiaForcedSources_midpointMjdTai(self, alert):
        """Effective mid-visit time of each forced-photometry measurement, as MJD TAI."""
        return self._light_curve(alert, "prvDiaForcedSources", "midpointMjdTai", np.float64)

    def get_prvDiaForcedSources_psfFlux(self, alert):
        """Point source model flux of each forced-photometry measurement [nJy]."""
        return self._light_curve(alert, "prvDiaForcedSources", "psfFlux", np.float32)

    def get_prvDiaForcedSources_psfFluxErr(self, alert):
        """Uncertainty of psfFlux for each forced-photometry measurement [nJy]."""
        return self._light_curve(alert, "prvDiaForcedSources", "psfFluxErr", np.float32)

    # --- getters: Pub/Sub message attributes ---
    def get_schema_version(self, alert):
        """LSST alert schema version the packet was written with, e.g. ``"v11_1"``."""
        return alert["attributes"]["schema_version"]

    def get_n_previous_detections(self, alert):
        """Number of previous detections (``prvDiaSources``) in the packet."""
        return int(alert["attributes"]["n_previous_detections"])

    def get_healpix9(self, alert):
        """HEALPix index of the source position at order 9 (nested)."""
        return int(alert["attributes"]["healpix9"])

    def get_healpix19(self, alert):
        """HEALPix index of the source position at order 19 (nested)."""
        return int(alert["attributes"]["healpix19"])

    def get_healpix29(self, alert):
        """HEALPix index of the source position at order 29 (nested)."""
        return int(alert["attributes"]["healpix29"])

    def get_kafka_timestamp(self, alert):
        """Timestamp of the alert in Rubin's Kafka stream [ms since the Unix epoch]."""
        return int(alert["attributes"]["kafka.timestamp"])

    # ==================== Collation methods ====================

    def collate_prvDiaSources_band(self, samples):
        """Collate the prvDiaSources band light curves."""
        return self._collate_padded(samples, "prvDiaSources_band", np.str_)

    def collate_prvDiaSources_midpointMjdTai(self, samples):
        """Collate the prvDiaSources midpointMjdTai light curves."""
        return self._collate_padded(samples, "prvDiaSources_midpointMjdTai", np.float64)

    def collate_prvDiaSources_psfFlux(self, samples):
        """Collate the prvDiaSources psfFlux light curves."""
        return collate_as_1d_light_curve(samples, "prvDiaSources_psfFlux")

    def collate_prvDiaSources_psfFluxErr(self, samples):
        """Collate the prvDiaSources psfFluxErr light curves."""
        return collate_as_1d_light_curve(samples, "prvDiaSources_psfFluxErr")

    def collate_prvDiaForcedSources_band(self, samples):
        """Collate the prvDiaForcedSources band light curves."""
        return self._collate_padded(samples, "prvDiaForcedSources_band", np.str_)

    def collate_prvDiaForcedSources_midpointMjdTai(self, samples):
        """Collate the prvDiaForcedSources midpointMjdTai light curves."""
        return self._collate_padded(samples, "prvDiaForcedSources_midpointMjdTai", np.float64)

    def collate_prvDiaForcedSources_psfFlux(self, samples):
        """Collate the prvDiaForcedSources psfFlux light curves."""
        return collate_as_1d_light_curve(samples, "prvDiaForcedSources_psfFlux")

    def collate_prvDiaForcedSources_psfFluxErr(self, samples):
        """Collate the prvDiaForcedSources psfFluxErr light curves."""
        return collate_as_1d_light_curve(samples, "prvDiaForcedSources_psfFluxErr")

    # ==================== Helpers ====================

    @staticmethod
    def _float(value):
        """Return ``value`` as a float, with a null (``None``) becoming NaN."""
        return np.nan if value is None else float(value)

    # The packet layout is the same one Fink forwards, so the light curve helpers are shared.
    _light_curve = staticmethod(FinkLsstConsumer._get_light_curve_values)
    _collate_padded = staticmethod(FinkLsstConsumer._collate_padded)
