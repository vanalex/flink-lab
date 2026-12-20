package com.alex.connectors.mysql.model;

import java.util.Objects;

/**
 * One row of {@code test.Student}, and the JSON shape of a record on the {@code student} topic:
 * <pre>{"id":1,"name":"student1","password":"password1","age":19}</pre>
 * Public fields and a no-arg constructor make it a Flink POJO and let Jackson bind it.
 */
public class Student {

    public int id;
    public String name;
    public String password;
    public int age;

    public Student() {
    }

    public Student(int id, String name, String password, int age) {
        this.id = id;
        this.name = name;
        this.password = password;
        this.age = age;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Student)) {
            return false;
        }
        Student s = (Student) o;
        return id == s.id && age == s.age && Objects.equals(name, s.name) && Objects.equals(password, s.password);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, name, password, age);
    }

    @Override
    public String toString() {
        return "Student{id=" + id + ", name='" + name + "', age=" + age + "}";
    }
}
