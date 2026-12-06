from mxpersist.struct_schema import Key, Persistable


@fieldwise_init
struct Customer(Persistable):
    comptime doc_name = String("customer")
    var id: Key[String]
    var name: String
    var age: Int
    var active: Bool


@fieldwise_init
struct Tag(Persistable):
    comptime doc_name = String("tag")
    var id: Key[Int]
    var label: String
