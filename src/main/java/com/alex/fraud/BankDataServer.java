package com.alex.fraud;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.net.ServerSocket;
import java.net.Socket;

public class BankDataServer {
  public static void main(String[] args) throws IOException {
    ServerSocket listener = new ServerSocket(9090);
    System.out.println("Bank Data Server started on port 9090");

    try {
      while (true) {
        Socket socket = listener.accept();
        System.out.println("Got new connection: " + socket.toString());

        BufferedReader br = null;
        try {
          br = new BufferedReader(new FileReader("./bank_data.txt"));
          PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
          String line;

          while ((line = br.readLine()) != null) {
            out.println(line);
            Thread.sleep(500);
          }

        } catch (InterruptedException e) {
          System.err.println("Thread interrupted: " + e.getMessage());
          Thread.currentThread().interrupt();
        } catch (IOException e) {
          System.err.println("IO error: " + e.getMessage());
        } finally {
          if (br != null) {
            br.close();
          }
          socket.close();
        }
      }
    } finally {
      listener.close();
    }
  }
}