"""Whether a reader of a grouped SELECT can tell how its rows were grouped.

With the resolver's hold_unread option (see lineage.Resolver), what a CTE or
derived table groups by counts for a reader only when the reader's results
depend on it. A reader that adds the groups back up the way each column adds
up, as a SUM over a SUM does, gets the same results whatever the grouping was.

These decide that from the sqlglot tree alone: regroups() and column_kind()
for the SELECT that groups, sees_grouping() and adds_up() for the one that
reads it, and SelectColumns for which output columns a GROUP BY or ORDER BY
names. lineage.resolver_digest() hashes this file with the resolver's.
"""

from sqlglot import exp

# column_kind() of a column a select groups by, or computes from what it groups
# by alone
KEY = "key"
# Aggregates whose per-group values add back up to the ungrouped ones, and the
# kind of column each computes: the per-group COUNTs add up by SUM
ADDS_UP = (
    (exp.Sum, "sum"),
    (exp.Count, "sum"),
    (exp.CountIf, "sum"),
    (exp.Min, "min"),
    (exp.Max, "max"),
    (exp.LogicalAnd, "and"),
    (exp.LogicalOr, "or"),
)
# The aggregate that adds the groups of each kind back up
READDS = {
    "sum": exp.Sum,
    "min": exp.Min,
    "max": exp.Max,
    "and": exp.LogicalAnd,
    "or": exp.LogicalOr,
}
# Aggregates that give the same result however often each value repeats, so
# reading a grouped column with them cannot see how many groups had it
REPEAT_BLIND = (exp.Min, exp.Max, exp.AnyValue, exp.LogicalAnd, exp.LogicalOr, exp.ApproxDistinct)
# What a cast may convert a re-aggregated value to and keep its sum and order.
# Not INT64, which rounds each group before they are summed, nor STRING, which
# puts '10' before '9'. Looker writes SUM(CAST(x AS NUMERIC)).
EXACT_CASTS = (exp.DataType.Type.DOUBLE, exp.DataType.Type.DECIMAL, exp.DataType.Type.BIGDECIMAL)


def windowed(agg):
    """Whether agg is a window function's, as in LAST_VALUE(x IGNORE NULLS)
    OVER (...), where IGNORE NULLS sits between the two."""
    p = agg.parent
    while isinstance(p, (exp.IgnoreNulls, exp.RespectNulls)):
        p = p.parent
    return isinstance(p, exp.Window)


def is_number(node):
    return isinstance(node, exp.Literal) and not node.is_string


def operand(node):
    """What node wraps, if it is a wrapper passes() may let a re-aggregated
    value through: a paren, a cast, a negation, COALESCE(x, ...), or x times
    or over a number. None otherwise."""
    if isinstance(node, (exp.Paren, exp.Cast, exp.Neg, exp.Coalesce)):
        return node.this
    if isinstance(node, (exp.Mul, exp.Div)) and is_number(node.expression):
        return node.this
    if isinstance(node, exp.Mul) and is_number(node.this):
        return node.expression
    return None


def passes(wrapper, inner, kind):
    """Whether a value of kind (column_kind()) wrapped in wrapper, as its
    operand inner, still adds up over the groups the same way. A sum does
    through scaling by a number and COALESCE(x, 0); any kind through a paren
    and a cast to EXACT_CASTS."""
    if isinstance(wrapper, exp.Paren):
        return True
    if isinstance(wrapper, exp.Cast):
        to = wrapper.args.get("to")
        return to is not None and to.this in EXACT_CASTS
    if kind != "sum":
        return False
    if isinstance(wrapper, exp.Neg):
        return True
    if isinstance(wrapper, exp.Coalesce):
        return inner is wrapper.this and all(is_number(e) for e in wrapper.expressions)
    if isinstance(wrapper, exp.Mul):
        return is_number(wrapper.expression if inner is wrapper.this else wrapper.this)
    if isinstance(wrapper, exp.Div):
        return inner is wrapper.this and is_number(wrapper.expression)
    return False


def regroups(select):
    """Whether select's GROUP BY decides what any reader computes from its
    rows, so that what it groups by counts for every reader.

    It does with ROLLUP, CUBE or GROUPING SETS, which add subtotal rows; with
    HAVING, QUALIFY or LIMIT, which pick rows by the per-group values; with
    DISTINCT; and with no aggregate at all, as the rows are then deduplicated.
    Otherwise it depends on how each reader reads the columns (see
    column_kind() and sees_grouping())."""
    group = select.args.get("group")
    if group is None:
        return False
    # GROUP BY ALL is a GROUP BY, not a grouping set
    if any(k not in ("expressions", "all") and v for k, v in group.args.items()):
        return True
    if any(select.args.get(k) for k in ("having", "qualify", "limit", "offset", "distinct")):
        return True
    return not any(
        a.find_ancestor(exp.Select) is select and not windowed(a)
        for proj in select.expressions
        for a in proj.find_all(exp.AggFunc)
    )


def column_kind(proj, select):
    """How a reader can add up the groups of select's output column proj: KEY
    for one with no aggregate, which GROUP BY makes a function of what it
    groups by; "sum", "min", "max", "and" or "or" for one aggregate that adds
    back up that way, through what passes() allows (SUM(x) / 28 and
    COALESCE(SUM(x), 0) still sum); None for anything else, as AVG(x),
    SUM(a) / SUM(b), COUNT(DISTINCT x) or a window function, whose sum over
    the groups depends on what they are."""
    node = proj.this if isinstance(proj, exp.Alias) else proj
    if node.find(exp.Window) or node.find(exp.Select):
        return None
    if not any(a.find_ancestor(exp.Select) is select for a in node.find_all(exp.AggFunc)):
        return KEY
    chain = []
    while (inner := operand(node)) is not None:
        chain.append((node, inner))
        node = inner
    if isinstance(node.this, exp.Distinct):
        return None
    kind = next((k for cls, k in ADDS_UP if isinstance(node, cls)), None)
    if kind is None or not all(passes(w, i, kind) for w, i in chain):
        return None
    return kind


def sees_grouping(kind, node, reader):
    """Whether reading a column of kind (column_kind()) at node, in the SELECT
    reader whose FROM has the column's source, can see how the source grouped
    it. Not when the column is re-aggregated the way it adds up, as
    COALESCE(SUM(t.dau * 1), 0) is for a SUM column, nor for a KEY column read
    outside any aggregate or by one blind to repeats, as COUNT(DISTINCT
    client_id) is. It can when node or reader is not known. Whether reader
    aggregates at all is adds_up()'s to say."""
    if node is None or kind is None or reader is None:
        return True
    child, p = node, node.parent
    while p is not None and p is not reader:
        if isinstance(p, exp.Select):
            return True  # a subquery that reads an outer column
        if isinstance(p, exp.AggFunc) and not windowed(p):
            if kind == KEY:
                return not (
                    isinstance(p, REPEAT_BLIND)
                    or (isinstance(p, exp.Count) and isinstance(p.this, exp.Distinct))
                )
            return not (isinstance(p, READDS[kind]) and child is p.this)
        if kind != KEY and not passes(p, child, kind):
            return True
        child, p = p, p.parent
    return kind != KEY


def adds_up(select):
    """Whether select aggregates its rows, so that a reader seeing none of
    its source's grouping in any column it reads sees none at all. Not when
    it lists the rows, or has an aggregate that reads none of its own columns,
    as COUNT(*) and SUM((SELECT 1)) count the groups."""
    if not isinstance(select, exp.Select):
        return False
    aggs = [
        a
        for a in select.find_all(exp.AggFunc)
        if a.find_ancestor(exp.Select) is select and not windowed(a)
    ]
    if not aggs and select.args.get("group") is None:
        return False
    return all(
        any(c.find_ancestor(exp.Select) is select for c in a.find_all(exp.Column)) for a in aggs
    )


class SelectColumns:
    """The output columns of one SELECT, for the clauses that name one by
    alias or position (GROUP BY 1, ORDER BY total) or by what it is (GROUP BY
    ALL).

    names has each in SELECT order. A star over a stored table hides where the
    later columns are, since a table's shape lists only the columns that carry
    a metric: from opaque_from on, positions are not known. bare are the
    columns such a star forwards. kinds is each column's column_kind(), kept
    only with a GROUP BY: for a split one's readers, and for what GROUP BY ALL
    or a position past a star groups by."""

    def __init__(self, select):
        self.select = select
        self.names = []
        self.opaque_from = None
        self.bare = set()
        self.kinds = {} if select.args.get("group") is not None else None

    def add(self, name, proj):
        """The next column: proj's, or one a star forwards when proj is None."""
        self.names.append(name)
        if self.kinds is not None:
            k = KEY if proj is None else column_kind(proj, self.select)
            self.kinds[name] = k if self.kinds.get(name, k) == k else None

    def hide(self):
        """Positions from the next column on are not known."""
        if self.opaque_from is None:
            self.opaque_from = len(self.names)

    def keys(self, start=0):
        """The columns from index start on that are not aggregates."""
        return {c for c in self.names[start:] if self.kinds[c] == KEY}

    def at(self, position, grouping):
        """The columns a 1-based position may mean in a GROUP BY (grouping) or
        an ORDER BY. From opaque_from on it may be any that is not an
        aggregate, and as every one a star selects has to be grouped by, GROUP
        BY 3 there means them all; ORDER BY 3 there means none."""
        if self.opaque_from is not None and position > self.opaque_from:
            return self.keys(self.opaque_from) if grouping else set()
        if 1 <= position <= len(self.names):
            return {self.names[position - 1]}
        return set()

    def mentioned(self, node):
        """The columns node names without a table, as HAVING s > 0 names s."""
        return {
            c.name.lower()
            for c in node.find_all(exp.Column)
            if not c.table and c.name.lower() in self.names
        }

    def named_by(self, arg, grouping):
        """(columns, rest) for a GROUP BY (grouping) or ORDER BY arg: the
        columns it names, and the expressions that are not one. ORDER BY total
        or GROUP BY install_source means the SELECT's column when there is
        one, even if a FROM table has a column of that name. GROUP BY ALL
        groups by every column that is not an aggregate."""
        columns = set()
        rest = []
        for n in arg.expressions if grouping else [o.this for o in arg.expressions]:
            if isinstance(n, exp.Column) and not n.table and n.name.lower() in self.names:
                columns.add(n.name.lower())
            elif is_number(n) and n.this.isdigit():
                columns |= self.at(int(n.this), grouping)
            else:
                rest.append(n)
        if grouping:
            if arg.args.get("all"):
                columns |= self.keys()
            for k, v in arg.args.items():  # ROLLUP, CUBE, GROUPING SETS
                if k not in ("expressions", "all") and isinstance(v, (exp.Expression, list)):
                    rest += v if isinstance(v, list) else [v]
        return columns, rest
