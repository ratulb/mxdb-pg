comptime MAX_STATEMENTS = 64


@fieldwise_init
struct StatementEntry(Movable):
    var sql: String
    var name: String
    var invalid: Bool


@fieldwise_init
struct PreparedPlan(Movable):
    var name: String
    var close: Optional[String]


struct StatementCache(Movable):
    var entries: List[StatementEntry]
    var capacity: Int
    var next_id: Int
    var evict_at: Int

    def __init__(out self, capacity: Int = MAX_STATEMENTS) raises:
        if capacity < 1 or capacity > MAX_STATEMENTS:
            raise Error("statement cache: invalid capacity")
        self.entries = List[StatementEntry]()
        self.capacity = capacity
        self.next_id = 1
        self.evict_at = 0

    def lookup(self, sql: String) -> Optional[String]:
        for i in range(len(self.entries)):
            if self.entries[i].sql == sql and not self.entries[i].invalid:
                return Optional[String](self.entries[i].name)
        return Optional[String]()

    def prepare(mut self, sql: String) raises -> PreparedPlan:
        for i in range(len(self.entries)):
            if self.entries[i].sql == sql:
                var revive = self.entries[i].invalid
                self.entries[i].invalid = False
                if revive:
                    # The server still holds this name (invalidation is
                    # client-side only); close it before re-parsing or
                    # PG raises 42P05 (prepared statement already exists).
                    return PreparedPlan(
                        self.entries[i].name,
                        Optional[String](self.entries[i].name.copy()),
                    )
                return PreparedPlan(self.entries[i].name, Optional[String]())
        var name = String("pg_stmt_") + String(self.next_id)
        var close = Optional[String]()
        if len(self.entries) < self.capacity:
            self.entries.append(StatementEntry(sql, name, False))
        else:
            var index = self.evict_at
            close = Optional[String](self.entries[index].name)
            self.entries[index] = StatementEntry(sql, name, False)
            self.evict_at = (index + 1) % self.capacity
        self.next_id += 1
        return PreparedPlan(name, close^)

    def invalidate(mut self, sql: String):
        for i in range(len(self.entries)):
            if self.entries[i].sql == sql:
                self.entries[i].invalid = True
                return
