package org.example.flink.model;

public class HouseEvent {

    public String house;
    public String character;
    public int score;

    public HouseEvent() {}

    public HouseEvent(String house, String character, int score) {
        this.house = house;
        this.character = character;
        this.score = score;
    }

    @Override
    public String toString() {
        return "HouseEvent{" +
                "house='" + house + '\'' +
                ", character='" + character + '\'' +
                ", score=" + score +
                '}';
    }
}
