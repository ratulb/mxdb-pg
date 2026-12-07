from mxpersist.struct_schema import Key, Link, Persistable, Row


@fieldwise_init
struct Customer(Persistable):
    comptime doc_name = String("customer")
    var id: Key[String]
    var name: String
    var age: Int
    var active: Bool

    @staticmethod
    def from_row(row: Row) raises -> Self:
        return Self(
            Key[String](row.text("id")),
            row.text("name"),
            row.int("age"),
            row.bool("active"),
        )


@fieldwise_init
struct Order(Persistable):
    comptime doc_name = String("order")
    var id: Key[String]
    var customer: Link[Customer]
    var total: Int

    @staticmethod
    def from_row(row: Row) raises -> Self:
        return Self(
            Key[String](row.text("id")),
            Link[Customer](row.text("customer")),
            row.int("total"),
        )


@fieldwise_init
struct Tag(Persistable):
    comptime doc_name = String("tag")
    var id: Key[Int]
    var label: String

    @staticmethod
    def from_row(row: Row) raises -> Self:
        return Self(Key[Int](row.int("id")), row.text("label"))
