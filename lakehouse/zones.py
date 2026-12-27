"""Taxi zones inside Manhattan's congestion toll area (south of 60th Street).

The list was written from the TLC zone map. `pipeline.check_zone_list` tests it against the data
itself: since 5 January 2025 every trip that touches the toll area carries a fee column, so trips that
start and end inside these zones should nearly all have paid it.
"""
TOLL_ZONES = [4, 12, 13, 45, 48, 50, 68, 79, 87, 88, 90, 100, 107, 113, 114, 125, 137, 144, 148, 158,
              161, 162, 163, 164, 170, 186, 209, 211, 224, 229, 230, 231, 232, 233, 234, 246, 249, 261]
AIRPORTS = [1, 132, 138]
TOLL_START = "2025-01-05"
