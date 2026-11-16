"""编排模块导入无需 API Key，不运行 Agent。"""

from agent.graph import build_graph
from agent.nodes.investigate import investigate
from agent.nodes.router import route_next


def test_graph_entry_points_import() -> None:
    assert all(callable(entry) for entry in (build_graph, investigate, route_next))
