import math
from typing import Protocol

from app.config import get_settings
from app.models.order import OrderStatus

_EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)

    a = (
        math.sin(d_phi / 2.0) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2.0) ** 2
    )
    return 2.0 * _EARTH_RADIUS_KM * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


class RoutingProvider(Protocol):
    def road_distance_km(
        self, lat1: float, lng1: float, lat2: float, lng2: float
    ) -> float: ...

    def travel_minutes(self, distance_km: float) -> float: ...


class HaversineRoutingProvider:
    def __init__(
        self,
        *,
        circuity_factor: float | None = None,
        avg_speed_kmh: float | None = None,
    ) -> None:
        settings = get_settings()
        self.circuity_factor = (
            settings.road_circuity_factor
            if circuity_factor is None
            else circuity_factor
        )
        self.avg_speed_kmh = (
            settings.avg_rider_speed_kmh if avg_speed_kmh is None else avg_speed_kmh
        )

    def road_distance_km(
        self, lat1: float, lng1: float, lat2: float, lng2: float
    ) -> float:
        return haversine_km(lat1, lng1, lat2, lng2) * self.circuity_factor

    def travel_minutes(self, distance_km: float) -> float:
        if distance_km <= 0:
            return 0.0
        return (distance_km / max(1.0, self.avg_speed_kmh)) * 60.0


def get_routing_provider() -> HaversineRoutingProvider:
    return HaversineRoutingProvider()


def estimate_order_eta_minutes(
    *,
    status: OrderStatus,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_lat: float | None = None,
    rider_lng: float | None = None,
) -> float | None:
    """Compute realistic ETA in minutes from current order status and rider position."""
    if status in (OrderStatus.DELIVERED, OrderStatus.CANCELLED):
        return 0.0

    settings = get_settings()
    router = get_routing_provider()

    if status == OrderStatus.PICKED_UP:
        if rider_lat is not None and rider_lng is not None:
            dist = router.road_distance_km(rider_lat, rider_lng, dropoff_lat, dropoff_lng)
        else:
            dist = router.road_distance_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
        return round(max(1.0, router.travel_minutes(dist)), 1)

    if status == OrderStatus.READY:
        leg_to_customer = router.road_distance_km(
            pickup_lat, pickup_lng, dropoff_lat, dropoff_lng
        )
        leg_to_kitchen = (
            router.road_distance_km(rider_lat, rider_lng, pickup_lat, pickup_lng)
            if rider_lat is not None and rider_lng is not None
            else 1.5  # conservative estimate while waiting for rider assignment
        )
        eta = router.travel_minutes(leg_to_kitchen + leg_to_customer) + settings.pickup_buffer_minutes
        return round(max(1.0, eta), 1)

    # PLACED or ACCEPTED: prep estimate + pickup-to-dropoff transit
    transit = router.travel_minutes(
        router.road_distance_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    )
    prep_estimate = 15.0 if status == OrderStatus.PLACED else 10.0
    return round(prep_estimate + settings.pickup_buffer_minutes + transit, 1)


def compute_batch_added_detour_km(
    *,
    pickup_lat: float,
    pickup_lng: float,
    drop_a_lat: float,
    drop_a_lng: float,
    drop_b_lat: float,
    drop_b_lng: float,
) -> float:
    """Return added road distance (km) over solo legs for the shorter of P->A->B or P->B->A."""
    router = get_routing_provider()
    p_to_a = router.road_distance_km(pickup_lat, pickup_lng, drop_a_lat, drop_a_lng)
    p_to_b = router.road_distance_km(pickup_lat, pickup_lng, drop_b_lat, drop_b_lng)
    a_to_b = router.road_distance_km(drop_a_lat, drop_a_lng, drop_b_lat, drop_b_lng)

    route_ab = p_to_a + a_to_b
    route_ba = p_to_b + a_to_b
    best_combined = min(route_ab, route_ba)
    # Added detour beyond the longer single dropoff leg
    baseline = max(p_to_a, p_to_b)
    return round(max(0.0, best_combined - baseline), 3)