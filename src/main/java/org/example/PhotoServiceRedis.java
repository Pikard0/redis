package org.example;

import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;

import java.time.Instant;
import java.util.*;

public class PhotoServiceRedis {
    private final JedisPool pool;

    public PhotoServiceRedis(String host, int port) {
        this.pool = new JedisPool(host, port);
    }

    public void createUser(String userId, Map<String, String> fields) {
        try (Jedis j = pool.getResource()) {
            String key = "user:" + userId;
            j.hset(key, fields);
            j.sadd("users", userId);
        }
    }

    public Map<String, String> getUser(String userId) {
        try (Jedis j = pool.getResource()) {
            return j.hgetAll("user:" + userId);
        }
    }

    public void updateUser(String userId, Map<String, String> fields) {
        try (Jedis j = pool.getResource()) {
            j.hset("user:" + userId, fields);
        }
    }

    public void deleteUser(String userId) {
        try (Jedis j = pool.getResource()) {
            j.del("user:" + userId);
            j.srem("users", userId);
        }
    }

    public String createPhoto(String ownerId, Map<String, String> fields) {
        try (Jedis j = pool.getResource()) {
            String photoId = String.valueOf(j.incr("next:photo:id"));
            String key = "photo:" + photoId;
            fields.put("ownerId", ownerId);
            fields.put("createdAt", String.valueOf(Instant.now().getEpochSecond()));
            j.hset(key, fields);
            j.lpush("user:" + ownerId + ":photos", photoId);
            j.sadd("photos", photoId);
            return photoId;
        }
    }

    public Map<String, String> getPhoto(String photoId) {
        try (Jedis j = pool.getResource()) {
            return j.hgetAll("photo:" + photoId);
        }
    }

    public void updatePhoto(String photoId, Map<String, String> fields) {
        try (Jedis j = pool.getResource()) {
            j.hset("photo:" + photoId, fields);
        }
    }

    public void deletePhoto(String photoId) {
        try (Jedis j = pool.getResource()) {
            Map<String, String> photo = j.hgetAll("photo:" + photoId);
            if (photo != null && photo.containsKey("ownerId")) {
                String owner = photo.get("ownerId");
                j.lrem("user:" + owner + ":photos", 0, photoId);
            }
            j.del("photo:" + photoId);
            j.srem("photos", photoId);
            j.del("photo:" + photoId + ":comments");
            j.del("photo:" + photoId + ":tags");
            j.del("photo:" + photoId + ":likes");
        }
    }

    public void addFriend(String userId, String friendId) {
        try (Jedis j = pool.getResource()) {
            j.sadd("user:" + userId + ":friends", friendId);
            j.sadd("user:" + friendId + ":friends", userId); // mutual
        }
    }

    public Set<String> getFriends(String userId) {
        try (Jedis j = pool.getResource()) {
            return j.smembers("user:" + userId + ":friends");
        }
    }

    public void removeFriend(String userId, String friendId) {
        try (Jedis j = pool.getResource()) {
            j.srem("user:" + userId + ":friends", friendId);
            j.srem("user:" + friendId + ":friends", userId);
        }
    }

    public String addComment(String photoId, String authorId, String text) {
        try (Jedis j = pool.getResource()) {
            String commentId = String.valueOf(j.incr("next:comment:id"));
            String key = "comment:" + commentId;
            Map<String, String> c = new HashMap<>();
            c.put("photoId", photoId);
            c.put("authorId", authorId);
            c.put("text", text);
            c.put("createdAt", String.valueOf(Instant.now().getEpochSecond()));
            j.hset(key, c);
            j.lpush("photo:" + photoId + ":comments", commentId);
            return commentId;
        }
    }

    public List<Map<String, String>> getComments(String photoId, int start, int end) {
        try (Jedis j = pool.getResource()) {
            List<String> ids = j.lrange("photo:" + photoId + ":comments", start, end);
            List<Map<String, String>> result = new ArrayList<>();
            for (String id : ids) {
                result.add(j.hgetAll("comment:" + id));
            }
            return result;
        }
    }

    public void deleteComment(String commentId, String photoId) {
        try (Jedis j = pool.getResource()) {
            j.del("comment:" + commentId);
            j.lrem("photo:" + photoId + ":comments", 0, commentId);
        }
    }


    public void addTagToPhoto(String photoId, String tag) {
        try (Jedis j = pool.getResource()) {
            j.sadd("photo:" + photoId + ":tags", tag);
            j.sadd("tag:" + tag + ":photos", photoId);
        }
    }

    public Set<String> getPhotosByTag(String tag) {
        try (Jedis j = pool.getResource()) {
            return j.smembers("tag:" + tag + ":photos");
        }
    }

    public Set<String> getTagsForPhoto(String photoId) {
        try (Jedis j = pool.getResource()) {
            return j.smembers("photo:" + photoId + ":tags");
        }
    }


    public void likePhoto(String photoId, String userId) {
        try (Jedis j = pool.getResource()) {
            double score = Instant.now().getEpochSecond();
            j.zadd("photo:" + photoId + ":likes", score, userId);
        }
    }

    public long getLikesCount(String photoId) {
        try (Jedis j = pool.getResource()) {
            return j.zcard("photo:" + photoId + ":likes");
        }
    }

    public void close() {
        pool.close();
    }

    public static void main(String[] args) {
        PhotoServiceRedis service = new PhotoServiceRedis("localhost", 6379);

        service.createUser("u1", Map.of("name","Artem","group","243-3","bio","I am Artem"));
        service.createUser("u2", Map.of("name","Olena","group","243-3","bio","Photographer"));
        service.createUser("u3", Map.of("name","Ivan","group","243-3","bio","Traveler"));
        service.createUser("u4", Map.of("name","Sofia","group","243-3","bio","Designer"));
        service.createUser("u5", Map.of("name","Maks","group","243-3","bio","Student"));

        String p1 = service.createPhoto("u1", new HashMap<>(Map.of("title","Sunset","file","/img/sunset.jpg","visibility","public")));
        String p2 = service.createPhoto("u2", new HashMap<>(Map.of("title","City","file","/img/city.jpg","visibility","public")));
        String p3 = service.createPhoto("u3", new HashMap<>(Map.of("title","Mountains","file","/img/mountains.jpg","visibility","friends")));
        String p4 = service.createPhoto("u4", new HashMap<>(Map.of("title","Portrait","file","/img/portrait.jpg","visibility","public")));
        String p5 = service.createPhoto("u5", new HashMap<>(Map.of("title","Food","file","/img/food.jpg","visibility","public")));

        service.addFriend("u1","u2");
        service.addFriend("u1","u3");
        service.addFriend("u2","u4");

        service.addComment(p1,"u2","Great shot!");
        service.addComment(p1,"u3","Amazing colors");
        service.addComment(p3,"u1","Where is this?");

        service.addTagToPhoto(p1,"sunset");
        service.addTagToPhoto(p1,"nature");
        service.addTagToPhoto(p3,"mountains");

        service.likePhoto(p1,"u2");
        service.likePhoto(p1,"u3");

        System.out.println("User u1: " + service.getUser("u1"));
        System.out.println("Photo p1: " + service.getPhoto(p1));
        System.out.println("p1 comments: " + service.getComments(p1,0,10));
        System.out.println("Photos with tag 'sunset': " + service.getPhotosByTag("sunset"));
        System.out.println("u1 friends: " + service.getFriends("u1"));
        System.out.println("p1 likes: " + service.getLikesCount(p1));

        service.close();
    }
}
