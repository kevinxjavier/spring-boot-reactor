package com.kevinpina.model;

import java.util.ArrayList;
import java.util.List;

import lombok.ToString;

@ToString
public class Comentarios {

	private List<String> comentarios;

	public Comentarios() {
		comentarios = new ArrayList<>();
	}

	public void addComentarios(String comentario) {
		this.comentarios.add(comentario);
	}

}
