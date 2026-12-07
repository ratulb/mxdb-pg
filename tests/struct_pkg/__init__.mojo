from mxtree import XMLform

from mxpersist.struct_schema import Key, Persistable


@fieldwise_init
struct Customer(Persistable):
    comptime doc_name = String("customer")
    var id: Key[String]
    var name: String
    var age: Int
    var active: Bool

    @staticmethod
    def from_body(root: XMLform) raises -> Self:
        var id = String()
        var name = String()
        var age = 0
        var active = False
        for c in root.children():
            var tag = String(c.tag())
            if tag == "id":
                id = c.text()
            elif tag == "name":
                name = c.text()
            elif tag == "age":
                age = Int(c.text())
            elif tag == "active":
                active = c.text() == "true"
        return Self(Key[String](id), name, age, active)


@fieldwise_init
struct Tag(Persistable):
    comptime doc_name = String("tag")
    var id: Key[Int]
    var label: String

    @staticmethod
    def from_body(root: XMLform) raises -> Self:
        var id = 0
        var label = String()
        for c in root.children():
            var tag = String(c.tag())
            if tag == "id":
                id = Int(c.text())
            elif tag == "label":
                label = c.text()
        return Self(Key[Int](id), label)
